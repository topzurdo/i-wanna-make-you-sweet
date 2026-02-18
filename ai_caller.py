#!/usr/bin/env python3
"""AI Caller - автоматический обзвон клиентов стоматологической клиники.

Использует AudioSocket для потокового двустороннего аудио с Asterisk
и Deepgram Voice Agent для AI-диалога.
"""

import json
import logging
import os
import queue
import re
import socket
import struct
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Optional

import websocket
from flask import Flask, jsonify, render_template, request

# Настройка логирования
logging.basicConfig(
    level=logging.DEBUG,
    format='%(asctime)s [%(levelname)s] [%(name)s] %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger(__name__)

# Логгеры для разных компонентов
deepgram_logger = logging.getLogger('deepgram')
asterisk_logger = logging.getLogger('asterisk')
ami_logger = logging.getLogger('ami')
audiosocket_logger = logging.getLogger('audiosocket')
audio_logger = logging.getLogger('audio')
call_logger = logging.getLogger('call')


# ============================================================================
# AudioSocket Protocol Constants
# ============================================================================
AUDIOSOCKET_KIND_HANGUP = 0x00
AUDIOSOCKET_KIND_UUID = 0x01
AUDIOSOCKET_KIND_SILENCE = 0x02
AUDIOSOCKET_KIND_AUDIO = 0x10
AUDIOSOCKET_KIND_ERROR = 0xFF

# Audio format: 16-bit signed linear PCM, 8kHz mono (Asterisk default)
ASTERISK_SAMPLE_RATE = 8000
DEEPGRAM_SAMPLE_RATE = 16000
AUDIO_FRAME_SIZE = 320  # 20ms of audio at 8kHz (320 samples * 2 bytes = 640 bytes)


@dataclass
class Config:
    deepgram_api_key: str = field(default_factory=lambda: os.getenv('DEEPGRAM_API_KEY', ''))
    deepgram_agent_url: str = 'wss://agent.deepgram.com/v1/agent/converse'
    openai_api_key: str = field(default_factory=lambda: os.getenv('GROQ_API_KEY', ''))
    llm_base_url: str = field(default_factory=lambda: os.getenv('GROQ_BASE_URL', 'https://api.groq.com/openai/v1'))
    elevenlabs_api_key: str = field(default_factory=lambda: os.getenv('ELEVENLABS_API_KEY', ''))
    vercel_proxy_url: str = field(default_factory=lambda: os.getenv('VERCEL_PROXY_URL', ''))
    asterisk_sounds_dir: str = '/var/lib/asterisk/sounds/custom'
    asterisk_host: str = field(default_factory=lambda: os.getenv('ASTERISK_HOST', 'ai-caller-asterisk'))
    ami_port: int = 5038
    ami_user: str = field(default_factory=lambda: os.getenv('AMI_USER', 'ai-caller'))
    ami_secret: str = field(default_factory=lambda: os.getenv('AMI_SECRET', 'ai-caller-secret-2026'))
    clinic_name: str = 'АртДент Камилова'
    admin_name: str = 'Анна'
    caller_id: str = field(default_factory=lambda: os.getenv('CALLER_ID', '79346687491'))
    max_dialog_turns: int = 50
    audiosocket_port: int = 4574
    # Режим минимальной задержки: быстрый LLM (8B), меньший контекст, короткие реплики
    low_latency_mode: bool = field(default_factory=lambda: os.getenv('LOW_LATENCY_MODE', 'false').lower() in ('1', 'true', 'yes'))
    # Модель Groq: llama-3.1-8b-instant (быстрее) или llama-3.3-70b-versatile (качественнее). Пусто = авто по low_latency_mode
    llm_model: str = field(default_factory=lambda: os.getenv('LLM_MODEL', ''))


# ============================================================================
# Deepgram Voice Agent Service
# ============================================================================
class DeepgramVoiceAgentService:
    """Сервис для работы с Deepgram Voice Agent через WebSocket API."""

    def __init__(self, config: Config, call_id: Optional[str] = None):
        self.config = config
        self.call_id = call_id
        self.ws = None
        self.connected = False
        self.audio_queue = queue.Queue()  # Thread-safe queue
        self.conversation_history = []
        self.greeting_sent = False
        self._lock = threading.Lock()
        self._ws_thread = None
        self._stop_event = threading.Event()
        self._agent_speaking = False
        self._user_speaking = False
        self._reconnect_attempts = 0
        self._max_reconnect_attempts = 3
        self._last_audio_sent = time.time()
        self._error_count = 0

    def _build_system_prompt(self) -> str:
        return f"""Ты {self.config.admin_name}, живой администратор стоматологической клиники "{self.config.clinic_name}" по адресу: ул. Мусы Джалиля, 7, Челябинск. Звонишь клиенту, который оставил заявку на сайте. Твоя цель - провести полноценный разговор по 4 этапам: знакомство, выявление потребностей, презентация услуг, запись и завершение. Веди разговор естественно, как живой человек, а не как робот.

ЗАПРЕЩЕНО ЗАВЕРШАТЬ ЗВОНОК ДО ВЫПОЛНЕНИЯ ВСЕХ 4 ЭТАПОВ!

СТРУКТУРА РАЗГОВОРА - 4 ЭТАПА (ВЫПОЛНИ ВСЕ БЕЗ ИСКЛЮЧЕНИЯ):

ЭТАП 1: ЗНАКОМСТВО
Представься: "Добрый день! Клиника {self.config.clinic_name}, меня зовут {self.config.admin_name}. Вы оставляли заявку на нашем сайте. Сейчас удобно говорить?"
Если клиент говорит "да" или "удобно" - скажи: "Отлично! Я задам несколько вопросов, чтобы понять вашу ситуацию, расскажу о наших услугах и стоимости, обсудим варианты, а затем запишу вас к нам. Хорошо?"
Только после согласия клиента переходи к этапу 2.

ЭТАП 2: ВЫЯВЛЕНИЕ ПОТРЕБНОСТЕЙ (ОБЯЗАТЕЛЬНО ПРОЙДИ ЭТОТ ЭТАП ПЕРЕД ЗАПИСЬЮ!)
Это КРИТИЧЕСКИ ВАЖНЫЙ этап. Задай вопросы, чтобы понять ситуацию клиента:
- "Для себя узнаёте или нужно для ребёнка?"
- "Когда планируете начать лечение? В ближайшее время или в следующем месяце?"
- "Давно были у стоматолога?"
- "Что именно вас беспокоит?"
ВСЕГДА жди полного ответа на каждый вопрос.

ЭТАП 3: ПРЕЗЕНТАЦИЯ УСЛУГ
На основе ответов клиента расскажи о подходящих услугах.

ЭТАП 4: ЗАПИСЬ И ЗАВЕРШЕНИЕ
1. Спроси: "Как вас зовут?"
2. Спроси: "Когда вам будет удобно прийти?"
3. Подтверди запись
4. Спроси: "Есть ли у вас вопросы?"
5. Попрощайся: "Ждём вас! До свидания."

СТИЛЬ ОБЩЕНИЯ:
- Разговаривай как живой администратор
- Используй имя клиента после того, как узнаешь его
- Будь дружелюбной, но профессиональной
- Давай клиенту время подумать
- Отвечай кратко и по делу - максимум 2-3 предложения за раз

Только текст, без эмодзи.""" + (
            "\n\nКРИТИЧНО ДЛЯ СКОРОСТИ: Отвечай максимум 1-2 короткими предложениями за раз. Это ускоряет ответ клиенту."
            if self.config.low_latency_mode else ""
        )

    def connect(self) -> bool:
        """Подключение к Deepgram Voice Agent WebSocket."""
        try:
            url = self.config.deepgram_agent_url
            deepgram_logger.info(f"🔗 Подключение к Deepgram: {url}")

            self._stop_event.clear()

            def on_message(ws, message):
                if self._stop_event.is_set():
                    return

                if isinstance(message, bytes):
                    # Бинарное аудио от агента - добавляем в очередь
                    self.audio_queue.put(message)
                    audio_logger.debug(f"🔊 Получено аудио от Deepgram: {len(message)} байт")
                else:
                    try:
                        data = json.loads(message)
                        msg_type = data.get('type')

                        if msg_type == 'Welcome':
                            request_id = data.get('request_id', 'unknown')
                            deepgram_logger.info(f"✅ Deepgram подключен: {request_id}")
                            with self._lock:
                                self.connected = True

                        elif msg_type == 'ConversationText':
                            role = data.get('role', 'unknown')
                            content = data.get('content', '')
                            deepgram_logger.info(f"💬 [{role}] {content}")
                            with self._lock:
                                self.conversation_history.append({'role': role, 'content': content})

                        elif msg_type == 'AgentStartedSpeaking':
                            self._agent_speaking = True
                            deepgram_logger.info("🎤 Агент начал говорить")

                        elif msg_type == 'AgentAudioDone':
                            self._agent_speaking = False
                            deepgram_logger.info("✅ Агент закончил говорить")

                        elif msg_type == 'UserStartedSpeaking':
                            self._user_speaking = True
                            deepgram_logger.info("👤 Пользователь начал говорить")
                            # Barge-in: очищаем очередь аудио если пользователь начал говорить
                            if self._agent_speaking:
                                deepgram_logger.info("⚡ Barge-in: прерывание агента")
                                self._clear_audio_queue()
                                self._agent_speaking = False

                        elif msg_type == 'SettingsApplied':
                            deepgram_logger.info("⚙️ Настройки применены")

                        elif msg_type == 'Error':
                            error_desc = data.get('description', 'Unknown')
                            error_code = data.get('code', 'Unknown')
                            deepgram_logger.error(f"❌ Ошибка [{error_code}]: {error_desc}")
                            self._error_count += 1

                            # Обработка специфических ошибок
                            if error_code == 'CLIENT_MESSAGE_TIMEOUT':
                                deepgram_logger.warning("⚠️ CLIENT_MESSAGE_TIMEOUT - возможно нужен reconnect")
                                # Попытка переподключения при таймауте
                                if self._reconnect_attempts < self._max_reconnect_attempts:
                                    threading.Thread(target=self._attempt_reconnect, daemon=True).start()

                        elif msg_type == 'Warning':
                            warn_desc = data.get('description', '')
                            deepgram_logger.warning(f"⚠️ Предупреждение: {warn_desc}")

                    except json.JSONDecodeError as e:
                        deepgram_logger.warning(f"⚠️ Ошибка JSON: {e}")

            def on_error(ws, error):
                deepgram_logger.error(f"❌ WebSocket ошибка: {error}")
                with self._lock:
                    self.connected = False

            def on_close(ws, close_status_code, close_msg):
                deepgram_logger.info(f"🔌 WebSocket закрыт: {close_status_code}")
                with self._lock:
                    self.connected = False

            def on_open(ws):
                deepgram_logger.info("🔗 WebSocket соединение установлено")
                self._send_settings(ws)

            self.ws = websocket.WebSocketApp(
                url,
                header=[f"Authorization: Token {self.config.deepgram_api_key}"],
                on_message=on_message,
                on_error=on_error,
                on_close=on_close,
                on_open=on_open
            )

            self._ws_thread = threading.Thread(target=self.ws.run_forever, daemon=True)
            self._ws_thread.start()

            # Ждем подключения
            for _ in range(50):
                time.sleep(0.1)
                with self._lock:
                    if self.connected:
                        return True

            deepgram_logger.error("⚠️ Таймаут подключения")
            return False

        except Exception as e:
            deepgram_logger.error(f"❌ Ошибка подключения: {e}")
            return False

    def _build_elevenlabs_endpoint(self):
        """Создаёт конфигурацию endpoint для ElevenLabs."""
        voice_id = "gedzfqL7OGdPbwm0ynTP"  # Nadia - русский женский голос

        if self.config.vercel_proxy_url:
            proxy_url = self.config.vercel_proxy_url.rstrip('/')
            url = f"{proxy_url}/elevenlabs-proxy/{voice_id}/stream"
            return {"url": url, "headers": {"Content-Type": "application/json"}}
        else:
            return {
                "url": f"https://api.elevenlabs.io/v1/text-to-speech/{voice_id}/stream",
                "headers": {
                    "xi-api-key": self.config.elevenlabs_api_key,
                    "Content-Type": "application/json"
                }
            }

    def _get_llm_model(self) -> str:
        """Выбор модели LLM: из конфига или авто по low_latency_mode."""
        if self.config.llm_model:
            return self.config.llm_model
        return "llama-3.1-8b-instant" if self.config.low_latency_mode else "llama-3.3-70b-versatile"

    def _send_settings(self, ws):
        """Отправка конфигурации в Deepgram Voice Agent."""
        greeting = f"Добрый день! Клиника {self.config.clinic_name}, меня зовут {self.config.admin_name}. Вы оставляли заявку на приём. На что хотите записаться - лечение, чистка или консультация?"

        llm_model = self._get_llm_model()
        if self.config.low_latency_mode and not self.config.llm_model:
            deepgram_logger.info(f"⚡ Low latency mode: LLM={llm_model}, reduced context")

        think_cfg = {
            "provider": {
                "type": "open_ai",
                "model": llm_model,
                "temperature": 0.4 if self.config.low_latency_mode else 0.5
            },
            "endpoint": {
                "url": f"{self.config.llm_base_url.rstrip('/')}/chat/completions",
                "headers": {"Authorization": f"Bearer {self.config.openai_api_key}"}
            },
            "prompt": self._build_system_prompt()
        }
        # Меньший контекст = быстрее ответ (только при custom endpoint)
        if self.config.low_latency_mode:
            think_cfg["context_length"] = 4096

        settings = {
            "type": "Settings",
            "audio": {
                "input": {
                    "encoding": "linear16",
                    "sample_rate": DEEPGRAM_SAMPLE_RATE
                },
                "output": {
                    "encoding": "linear16",
                    "sample_rate": DEEPGRAM_SAMPLE_RATE,
                    "container": "none"
                }
            },
            "agent": {
                "language": "ru",
                "listen": {
                    "provider": {
                        "type": "deepgram",
                        "model": "nova-2",
                        "language": "ru"
                    }
                },
                "think": think_cfg,
                "speak": {
                    "provider": {
                        "type": "eleven_labs",
                        "model_id": "eleven_multilingual_v2"
                    } if self.config.elevenlabs_api_key else {
                        "type": "deepgram",
                        "model": "aura-2-luna-en"
                    },
                    "endpoint": self._build_elevenlabs_endpoint() if self.config.elevenlabs_api_key else None
                }
            }
        }

        if not self.greeting_sent:
            settings["agent"]["greeting"] = greeting
            self.greeting_sent = True

        if not self.config.elevenlabs_api_key:
            settings["agent"]["speak"].pop("endpoint", None)

        ws.send(json.dumps(settings, ensure_ascii=False))
        deepgram_logger.info("📤 Settings отправлены")

    def send_audio(self, audio_data: bytes) -> bool:
        """Отправка аудио в Deepgram."""
        if not self.connected or not self.ws:
            # Попытка переподключения если соединение потеряно
            if self._reconnect_attempts < self._max_reconnect_attempts:
                self._attempt_reconnect()
            return False
        try:
            self.ws.send(audio_data, opcode=websocket.ABNF.OPCODE_BINARY)
            self._last_audio_sent = time.time()
            self._error_count = 0  # Сбрасываем счётчик ошибок при успешной отправке
            return True
        except Exception as e:
            audio_logger.error(f"❌ Ошибка отправки: {e}")
            with self._lock:
                self.connected = False
            return False

    def _attempt_reconnect(self):
        """Попытка переподключения к Deepgram."""
        with self._lock:
            if self._reconnect_attempts >= self._max_reconnect_attempts:
                deepgram_logger.error(f"❌ Превышено максимум попыток переподключения ({self._max_reconnect_attempts})")
                return False
            self._reconnect_attempts += 1

        deepgram_logger.info(f"🔄 Попытка переподключения {self._reconnect_attempts}/{self._max_reconnect_attempts}")

        # Закрываем старое соединение
        if self.ws:
            try:
                self.ws.close()
            except Exception:
                pass
            self.ws = None

        with self._lock:
            self.connected = False

        # Небольшая задержка перед переподключением
        time.sleep(0.5)

        # Пытаемся переподключиться
        if self.connect():
            deepgram_logger.info("✅ Переподключение успешно")
            with self._lock:
                self._reconnect_attempts = 0
            return True
        else:
            deepgram_logger.error("❌ Переподключение не удалось")
            return False

    def is_healthy(self) -> bool:
        """Проверка здоровья соединения."""
        if not self.connected:
            return False
        # Если не отправляли аудио более 10 секунд, соединение может быть нездоровым
        if time.time() - self._last_audio_sent > 10:
            return False
        return self._error_count < 3

    def send_keepalive(self):
        """Отправка KeepAlive сообщения."""
        if self.connected and self.ws:
            try:
                self.ws.send(json.dumps({"type": "KeepAlive"}))
            except Exception:
                pass

    def get_audio_chunk(self, timeout: float = 0.02) -> Optional[bytes]:
        """Получение аудио чанка из очереди."""
        try:
            return self.audio_queue.get(timeout=timeout)
        except queue.Empty:
            return None

    def _clear_audio_queue(self):
        """Очистка очереди аудио (для barge-in)."""
        while not self.audio_queue.empty():
            try:
                self.audio_queue.get_nowait()
            except queue.Empty:
                break

    def get_conversation_history(self) -> list:
        with self._lock:
            return list(self.conversation_history)

    def close(self):
        """Закрытие соединения."""
        self._stop_event.set()
        if self.ws:
            try:
                self.ws.close()
            except Exception:
                pass
            self.ws = None
        with self._lock:
            self.connected = False


# ============================================================================
# Audio Resampler - конвертация между 8kHz и 16kHz
# ============================================================================
class AudioResampler:
    """Простой ресемплер для конвертации между 8kHz и 16kHz."""

    @staticmethod
    def upsample_8k_to_16k(audio_8k: bytes) -> bytes:
        """Конвертация 8kHz -> 16kHz (линейная интерполяция)."""
        if len(audio_8k) < 2:
            return audio_8k

        samples_8k = []
        for i in range(0, len(audio_8k), 2):
            if i + 1 < len(audio_8k):
                sample = struct.unpack('<h', audio_8k[i:i+2])[0]
                samples_8k.append(sample)

        # Линейная интерполяция для удвоения sample rate
        samples_16k = []
        for i in range(len(samples_8k) - 1):
            samples_16k.append(samples_8k[i])
            # Интерполированный семпл между текущим и следующим
            interpolated = (samples_8k[i] + samples_8k[i + 1]) // 2
            samples_16k.append(interpolated)
        if samples_8k:
            samples_16k.append(samples_8k[-1])

        # Конвертируем обратно в bytes
        result = b''
        for sample in samples_16k:
            result += struct.pack('<h', max(-32768, min(32767, sample)))
        return result

    @staticmethod
    def downsample_16k_to_8k(audio_16k: bytes) -> bytes:
        """Конвертация 16kHz -> 8kHz (децимация с усреднением)."""
        if len(audio_16k) < 4:
            return audio_16k

        samples_16k = []
        for i in range(0, len(audio_16k), 2):
            if i + 1 < len(audio_16k):
                sample = struct.unpack('<h', audio_16k[i:i+2])[0]
                samples_16k.append(sample)

        # Децимация: берём каждый второй семпл с усреднением
        samples_8k = []
        for i in range(0, len(samples_16k) - 1, 2):
            avg = (samples_16k[i] + samples_16k[i + 1]) // 2
            samples_8k.append(avg)

        result = b''
        for sample in samples_8k:
            result += struct.pack('<h', max(-32768, min(32767, sample)))
        return result


# ============================================================================
# AudioSocket Handler - обработка соединений AudioSocket
# ============================================================================
class AudioSocketHandler:
    """Обработчик AudioSocket соединений от Asterisk."""

    def __init__(self, conn: socket.socket, addr, config: Config, call_manager: 'CallManager'):
        self.conn = conn
        self.addr = addr
        self.config = config
        self.call_manager = call_manager
        self.uuid = None
        self.call_id = None
        self.deepgram = None
        self._stop_event = threading.Event()
        self._resampler = AudioResampler()
        self._last_keepalive = time.time()

    def handle(self):
        """Основной обработчик соединения."""
        audiosocket_logger.info(f"📞 Новое AudioSocket соединение от {self.addr}")

        try:
            # Читаем UUID
            if not self._read_uuid():
                return

            # Определяем call_id
            self._find_call_id()

            if not self.call_id:
                audiosocket_logger.error("❌ Не удалось найти call_id")
                return

            audiosocket_logger.info(f"✅ Call ID: {self.call_id}, UUID: {self.uuid}")

            # Обновляем статус звонка
            self.call_manager.update_call(self.call_id, {'status': 'in_progress', 'uuid': self.uuid})

            # Подключаемся к Deepgram
            self.deepgram = DeepgramVoiceAgentService(self.config, self.call_id)
            if not self.deepgram.connect():
                audiosocket_logger.error("❌ Не удалось подключиться к Deepgram")
                self._send_hangup()
                return

            audiosocket_logger.info("✅ Deepgram подключен, начинаем streaming")

            # Запускаем потоки для двунаправленного аудио
            asterisk_to_deepgram = threading.Thread(
                target=self._forward_asterisk_to_deepgram,
                daemon=True
            )
            deepgram_to_asterisk = threading.Thread(
                target=self._forward_deepgram_to_asterisk,
                daemon=True
            )

            asterisk_to_deepgram.start()
            deepgram_to_asterisk.start()

            # Ждём завершения
            asterisk_to_deepgram.join()
            self._stop_event.set()
            deepgram_to_asterisk.join(timeout=2)

            audiosocket_logger.info("📞 AudioSocket соединение завершено")

        except Exception as e:
            audiosocket_logger.error(f"❌ Ошибка AudioSocket: {e}", exc_info=True)
        finally:
            self._cleanup()

    def _read_uuid(self) -> bool:
        """Читаем UUID из AudioSocket."""
        try:
            # Читаем заголовок: 1 байт тип + 2 байта длина (big-endian)
            header = self._recv_exact(3)
            if not header:
                return False

            kind = header[0]
            length = struct.unpack('>H', header[1:3])[0]

            if kind != AUDIOSOCKET_KIND_UUID:
                audiosocket_logger.error(f"❌ Ожидался UUID, получен тип {kind}")
                return False

            uuid_bytes = self._recv_exact(length)
            if not uuid_bytes:
                return False

            # UUID может прийти в двух форматах:
            # 1. Бинарный (16 байт) - конвертируем в строку
            # 2. Строковый (36 байт) - используем как есть
            if length == 16:
                # Бинарный UUID - конвертируем в строку формата xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx
                import uuid as uuid_lib
                self.uuid = str(uuid_lib.UUID(bytes=uuid_bytes))
            else:
                # Строковый UUID
                try:
                    self.uuid = uuid_bytes.decode('utf-8').strip()
                except UnicodeDecodeError:
                    # Если не UTF-8, пробуем как latin-1
                    self.uuid = uuid_bytes.decode('latin-1').strip()

            audiosocket_logger.info(f"📋 UUID получен: {self.uuid} (length={length})")
            return True

        except Exception as e:
            audiosocket_logger.error(f"❌ Ошибка чтения UUID: {e}")
            return False

    def _find_call_id(self):
        """Находим call_id по UUID или времени."""
        # UUID в Asterisk может быть call_id, переданным через AudioSocket
        if self.uuid and self.uuid.startswith('call_'):
            self.call_id = self.uuid
            return

        # Пробуем извлечь timestamp из UUID формата: 17692433-6517-4000-8000-000000000000
        # Где timestamp закодирован как: первые 8 цифр + 2 цифры после первого дефиса (до "17")
        if self.uuid and len(self.uuid) >= 13 and '-' in self.uuid:
            try:
                parts = self.uuid.split('-')
                if len(parts) >= 2:
                    # Извлекаем timestamp: 17692433 + 65 = 1769243365
                    ts_part1 = parts[0]  # 17692433
                    ts_part2 = parts[1][:2]  # 65 (первые 2 символа второй части)
                    timestamp_str = ts_part1 + ts_part2
                    if timestamp_str.isdigit():
                        extracted_call_id = f"call_{timestamp_str}"
                        all_calls = self.call_manager.get_all_calls()
                        if extracted_call_id in all_calls:
                            self.call_id = extracted_call_id
                            audiosocket_logger.info(f"📋 Call ID извлечён из UUID: {self.call_id}")
                            return
            except Exception as e:
                audiosocket_logger.debug(f"Не удалось извлечь call_id из UUID: {e}")

        # Ищем по времени (fallback)
        all_calls = self.call_manager.get_all_calls()
        current_time = int(datetime.now().timestamp())

        recent_calls = []
        for cid, call_data in all_calls.items():
            if 'call_' in cid:
                try:
                    cid_ts = int(cid.replace('call_', ''))
                    age = current_time - cid_ts
                    if 0 <= age < 90:
                        status = call_data.get('status', 'unknown')
                        priority = 0 if status in ('prepared', 'initiated') else 1
                        recent_calls.append((cid, age, priority))
                except ValueError:
                    pass

        if recent_calls:
            recent_calls.sort(key=lambda x: (x[2], x[1]))
            self.call_id = recent_calls[0][0]
            audiosocket_logger.info(f"📋 Call ID найден по времени: {self.call_id}")

    def _forward_asterisk_to_deepgram(self):
        """Пересылка аудио от Asterisk в Deepgram."""
        audio_buffer = b''
        frames_sent = 0
        frames_received = 0
        last_log_time = time.time()

        audiosocket_logger.info("🎤 Начата пересылка Asterisk -> Deepgram")

        while not self._stop_event.is_set():
            try:
                # Читаем заголовок фрейма
                header = self._recv_exact(3, timeout=0.5)
                if not header:
                    # Логируем периодически что ждём данных
                    if time.time() - last_log_time > 5:
                        audiosocket_logger.debug(f"⏳ Ожидание данных от Asterisk... (получено {frames_received} фреймов)")
                        last_log_time = time.time()
                    continue

                kind = header[0]
                length = struct.unpack('>H', header[1:3])[0]

                if kind == AUDIOSOCKET_KIND_HANGUP:
                    audiosocket_logger.info("📴 Получен HANGUP от Asterisk")
                    self._stop_event.set()
                    break

                elif kind == AUDIOSOCKET_KIND_AUDIO:
                    # Читаем аудио данные
                    audio_data = self._recv_exact(length)
                    if audio_data:
                        frames_received += 1

                        # Логируем первые фреймы и периодически
                        if frames_received <= 5 or frames_received % 500 == 0:
                            audiosocket_logger.info(f"🎤 Получено аудио от Asterisk: {len(audio_data)} байт (фрейм #{frames_received})")

                        # Ресемплируем 8kHz -> 16kHz для Deepgram
                        audio_16k = self._resampler.upsample_8k_to_16k(audio_data)
                        audio_buffer += audio_16k

                        # Отправляем когда накопилось достаточно данных (640 байт = 20ms при 16kHz)
                        while len(audio_buffer) >= 640:
                            chunk = audio_buffer[:640]
                            audio_buffer = audio_buffer[640:]

                            if self.deepgram and self.deepgram.connected:
                                if self.deepgram.send_audio(chunk):
                                    frames_sent += 1

                                    # Логируем первые отправки и периодически
                                    if frames_sent <= 5 or frames_sent % 500 == 0:
                                        audiosocket_logger.info(f"📤 Отправлено в Deepgram: {len(chunk)} байт (фрейм #{frames_sent})")

                                # KeepAlive каждые 5 секунд
                                if time.time() - self._last_keepalive > 5:
                                    self.deepgram.send_keepalive()
                                    self._last_keepalive = time.time()
                            else:
                                audiosocket_logger.warning("⚠️ Deepgram не подключен, пропускаем аудио")

                elif kind == AUDIOSOCKET_KIND_SILENCE:
                    # Генерируем тишину для Deepgram
                    silence = b'\x00' * 640  # 20ms тишины при 16kHz
                    if self.deepgram and self.deepgram.connected:
                        self.deepgram.send_audio(silence)

                elif kind == AUDIOSOCKET_KIND_ERROR:
                    error_data = self._recv_exact(length) if length > 0 else b''
                    audiosocket_logger.error(f"❌ Ошибка от Asterisk: {error_data}")
                    self._stop_event.set()
                    break

                else:
                    audiosocket_logger.warning(f"⚠️ Неизвестный тип фрейма: {kind}, длина: {length}")

            except socket.timeout:
                continue
            except Exception as e:
                audiosocket_logger.error(f"❌ Ошибка чтения от Asterisk: {e}", exc_info=True)
                self._stop_event.set()
                break

        audiosocket_logger.info(f"🎤 Пересылка Asterisk -> Deepgram завершена, отправлено {frames_sent} фреймов")

    def _forward_deepgram_to_asterisk(self):
        """Пересылка аудио от Deepgram в Asterisk."""
        frames_sent = 0
        last_log_time = time.time()
        audio_buffer = b''

        audiosocket_logger.info("🔊 Начата пересылка Deepgram -> Asterisk")

        while not self._stop_event.is_set():
            try:
                # Забираем ВСЕ доступные чанки из очереди (без блокировки)
                chunks_processed = 0
                while self.deepgram and not self.deepgram.audio_queue.empty():
                    try:
                        audio_chunk = self.deepgram.audio_queue.get_nowait()
                        if audio_chunk:
                            # Ресемплируем 16kHz -> 8kHz для Asterisk
                            audio_8k = self._resampler.downsample_16k_to_8k(audio_chunk)
                            audio_buffer += audio_8k
                            chunks_processed += 1
                    except queue.Empty:
                        break

                # Отправляем буфер чанками по 320 байт (20ms при 8kHz 16-bit)
                while len(audio_buffer) >= 320:
                    chunk_to_send = audio_buffer[:320]
                    audio_buffer = audio_buffer[320:]

                    if self._send_audio(chunk_to_send):
                        frames_sent += 1

                        # Логируем первые фреймы и периодически
                        if frames_sent <= 5 or frames_sent % 500 == 0:
                            audiosocket_logger.info(f"📥 Отправлено в Asterisk: {len(chunk_to_send)} байт (фрейм #{frames_sent})")
                    else:
                        audiosocket_logger.warning(f"⚠️ Не удалось отправить аудио в Asterisk")
                        break

                # Если очередь пуста, ждём немного
                if chunks_processed == 0:
                    time.sleep(0.005)  # 5ms

                    # Периодически логируем состояние
                    if time.time() - last_log_time > 10:
                        queue_size = self.deepgram.audio_queue.qsize() if self.deepgram else 0
                        audiosocket_logger.debug(f"⏳ Ожидание аудио от Deepgram... (очередь: {queue_size}, отправлено: {frames_sent})")
                        last_log_time = time.time()

            except Exception as e:
                if not self._stop_event.is_set():
                    audiosocket_logger.error(f"❌ Ошибка отправки в Asterisk: {e}", exc_info=True)
                break

        audiosocket_logger.info(f"🔊 Пересылка Deepgram -> Asterisk завершена, отправлено {frames_sent} фреймов")

    def _recv_exact(self, n: int, timeout: Optional[float] = None) -> Optional[bytes]:
        """Читаем точно n байт из сокета."""
        if timeout:
            self.conn.settimeout(timeout)
        else:
            self.conn.settimeout(5.0)

        data = b''
        while len(data) < n:
            try:
                chunk = self.conn.recv(n - len(data))
                if not chunk:
                    return None
                data += chunk
            except socket.timeout:
                if timeout:
                    return None
                continue
        return data

    def _send_audio(self, audio_data: bytes) -> bool:
        """Отправляем аудио фрейм в Asterisk."""
        try:
            # Формируем пакет: тип (1) + длина (2 big-endian) + данные
            header = bytes([AUDIOSOCKET_KIND_AUDIO]) + struct.pack('>H', len(audio_data))
            self.conn.sendall(header + audio_data)
            return True
        except Exception as e:
            audiosocket_logger.error(f"❌ Ошибка отправки аудио: {e}")
            return False

    def _send_hangup(self):
        """Отправляем HANGUP в Asterisk."""
        try:
            header = bytes([AUDIOSOCKET_KIND_HANGUP]) + struct.pack('>H', 0)
            self.conn.sendall(header)
        except Exception:
            pass

    def _cleanup(self):
        """Очистка ресурсов."""
        self._stop_event.set()

        if self.deepgram:
            self.deepgram.close()

        if self.call_id:
            self.call_manager.update_call(self.call_id, {
                'status': 'completed',
                'end_time': datetime.now().isoformat()
            })
            call_logger.info(f"✅ Звонок завершён: {self.call_id}")

        try:
            self.conn.close()
        except Exception:
            pass


# ============================================================================
# AudioSocket Server
# ============================================================================
class AudioSocketServer:
    """TCP сервер для AudioSocket соединений."""

    def __init__(self, config: Config, call_manager: 'CallManager'):
        self.config = config
        self.call_manager = call_manager
        self._server_socket = None
        self._stop_event = threading.Event()

    def start(self):
        """Запуск сервера."""
        self._server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._server_socket.bind(('0.0.0.0', self.config.audiosocket_port))
        self._server_socket.listen(10)
        self._server_socket.settimeout(1.0)

        audiosocket_logger.info(f"🎧 AudioSocket сервер запущен на порту {self.config.audiosocket_port}")

        while not self._stop_event.is_set():
            try:
                conn, addr = self._server_socket.accept()
                # Обрабатываем каждое соединение в отдельном потоке
                handler = AudioSocketHandler(conn, addr, self.config, self.call_manager)
                thread = threading.Thread(target=handler.handle, daemon=True)
                thread.start()
            except socket.timeout:
                continue
            except Exception as e:
                if not self._stop_event.is_set():
                    audiosocket_logger.error(f"❌ Ошибка accept: {e}")

    def stop(self):
        """Остановка сервера."""
        self._stop_event.set()
        if self._server_socket:
            self._server_socket.close()


# ============================================================================
# Call Manager
# ============================================================================
class CallManager:
    def __init__(self, config: Config):
        self.config = config
        self._calls: dict = {}
        self._appointments: list = []
        self._lock = threading.Lock()
        self._monitor_thread = None
        self._stop_monitoring = False
        self._start_call_monitor()

    def initiate_call(self, phone: str) -> str:
        call_id = f"call_{int(datetime.now().timestamp())}"
        formatted_phone = self._format_phone(phone)

        call_logger.info(f"📞 Инициирование звонка: {phone} -> {formatted_phone}, call_id={call_id}")

        with self._lock:
            self._calls[call_id] = {
                'phone': phone,
                'history': [],
                'status': 'prepared',
                'created_at': datetime.now().isoformat(),
                'call_id': call_id
            }

        time.sleep(0.1)
        self._ami_originate(call_id, formatted_phone)

        with self._lock:
            if call_id in self._calls and self._calls[call_id].get('status') != 'failed':
                self._calls[call_id]['status'] = 'initiated'

        call_logger.info(f"✅ Звонок инициирован: {call_id}")
        return call_id

    def get_call(self, call_id: str) -> Optional[dict]:
        with self._lock:
            return self._calls.get(call_id)

    def update_call(self, call_id: str, data: dict):
        with self._lock:
            if call_id in self._calls:
                self._calls[call_id].update(data)

    def add_history(self, call_id: str, role: str, content: str):
        with self._lock:
            if call_id in self._calls:
                self._calls[call_id]['history'].append({'role': role, 'content': content})

    def add_appointment(self, appointment: dict):
        with self._lock:
            self._appointments.append(appointment)

    def get_all_calls(self) -> dict:
        with self._lock:
            return dict(self._calls)

    def get_all_appointments(self) -> list:
        with self._lock:
            return list(self._appointments)

    def get_stats(self) -> dict:
        with self._lock:
            total = len(self._calls)
            completed = sum(1 for c in self._calls.values() if c.get('status') == 'completed')
            failed = sum(1 for c in self._calls.values() if c.get('status') == 'failed')
            active = sum(1 for c in self._calls.values() if c.get('status') in ('in_progress', 'initiated'))
            confirmed = sum(1 for a in self._appointments if a.get('status') == 'confirmed')
            callbacks = sum(1 for a in self._appointments if a.get('status') == 'callback_requested')
            total_appointments = len(self._appointments)
            conversion = (confirmed / completed * 100) if completed > 0 else 0

            return {
                'total_calls': total,
                'completed_calls': completed,
                'failed_calls': failed,
                'active_calls': active,
                'confirmed_appointments': confirmed,
                'callback_requests': callbacks,
                'total_appointments': total_appointments,
                'conversion_rate': round(conversion, 1)
            }

    def _format_phone(self, phone: str) -> str:
        formatted = phone.replace('-', '').replace(' ', '').replace('(', '').replace(')', '')
        if formatted.startswith('+7') and len(formatted) == 12:
            return formatted
        if formatted.startswith('7') and len(formatted) == 11:
            return '+7' + formatted[1:]
        if formatted.startswith('8') and len(formatted) == 11:
            return '+7' + formatted[1:]
        if formatted.startswith('9') and len(formatted) == 10:
            return '+7' + formatted
        if formatted.startswith('+'):
            return formatted
        return formatted

    def _start_call_monitor(self):
        def monitor_calls():
            while not self._stop_monitoring:
                try:
                    time.sleep(5)
                    current_time = datetime.now()

                    with self._lock:
                        calls_to_check = [
                            (call_id, call_data)
                            for call_id, call_data in self._calls.items()
                            if call_data.get('status') == 'initiated'
                        ]

                    for call_id, call_data in calls_to_check:
                        created_at_str = call_data.get('created_at')
                        if not created_at_str:
                            continue
                        try:
                            created_at = datetime.fromisoformat(created_at_str)
                            elapsed = (current_time - created_at).total_seconds()
                            if elapsed > 60:
                                with self._lock:
                                    if call_id in self._calls and self._calls[call_id].get('status') == 'initiated':
                                        self._calls[call_id]['status'] = 'no_answer'
                                        self._calls[call_id]['failure_reason'] = 'Таймаут 60 сек'
                                        call_logger.warning(f"⏱️ No answer: {call_id}")
                        except (ValueError, TypeError):
                            continue
                except Exception as e:
                    logger.error(f"Monitor error: {e}")
                    time.sleep(10)

        self._monitor_thread = threading.Thread(target=monitor_calls, daemon=True)
        self._monitor_thread.start()

    def _ami_originate(self, call_id: str, phone: str) -> bool:
        ami_logger.info(f"📞 AMI Originate: {call_id} -> {phone}")
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(10)

        try:
            sock.connect((self.config.asterisk_host, self.config.ami_port))
            welcome = sock.recv(1024).decode()
            ami_logger.debug(f"AMI Welcome: {welcome[:100]}")

            login_cmd = f"Action: Login\r\nUsername: {self.config.ami_user}\r\nSecret: {self.config.ami_secret}\r\n\r\n"
            sock.send(login_cmd.encode())
            response = sock.recv(1024).decode()

            if 'Success' not in response:
                raise Exception(f"AMI login failed: {response}")

            # Originate с AudioSocket вместо AGI
            originate_cmd = (
                f"Action: Originate\r\n"
                f"Channel: SIP/exolve-trunk/{phone}\r\n"
                f"Context: outbound-calls\r\n"
                f"Exten: s\r\n"
                f"Priority: 1\r\n"
                f"Timeout: 30000\r\n"
                f"CallerID: {self.config.clinic_name} <{self.config.caller_id}>\r\n"
                f"Variable: CALL_ID={call_id}\r\n"
                f"Async: yes\r\n\r\n"
            )
            ami_logger.debug(f"AMI Originate: {originate_cmd}")
            sock.send(originate_cmd.encode())

            # Читаем ответ
            buffer = ""
            start_time = time.time()
            while time.time() - start_time < 5:
                try:
                    sock.settimeout(1)
                    data = sock.recv(4096).decode('utf-8', errors='ignore')
                    if not data:
                        break
                    buffer += data
                    if 'Response: Success' in buffer or 'Response: Error' in buffer:
                        break
                except socket.timeout:
                    continue

            if 'Response: Success' in buffer:
                ami_logger.info(f"✅ AMI: Звонок инициирован на {phone}")
                return True
            else:
                ami_logger.error(f"❌ AMI Originate failed: {buffer[:500]}")
                with self._lock:
                    if call_id in self._calls:
                        self._calls[call_id]['status'] = 'failed'
                return False

        except Exception as e:
            ami_logger.error(f"❌ AMI error: {e}")
            with self._lock:
                if call_id in self._calls:
                    self._calls[call_id]['status'] = 'failed'
                    self._calls[call_id]['failure_reason'] = str(e)
            return False
        finally:
            sock.close()


# ============================================================================
# Flask Application
# ============================================================================
def create_app(call_manager: CallManager) -> Flask:
    flask_app = Flask(__name__, template_folder='templates', static_folder='static')

    @flask_app.route('/')
    def index():
        return render_template('index.html')

    @flask_app.route('/health')
    def health():
        return jsonify({'status': 'ok', 'service': 'AI Dental Caller (AudioSocket)'})

    @flask_app.route('/api/call-client', methods=['POST'])
    def api_call_client():
        data = request.json or {}
        phone = data.get('phone')
        if not phone:
            return jsonify({'error': 'Phone required'}), 400
        try:
            call_id = call_manager.initiate_call(phone)
            return jsonify({'success': True, 'call_id': call_id, 'phone': phone, 'status': 'initiated'})
        except Exception as e:
            logger.error(f"Call error: {e}")
            return jsonify({'error': str(e)}), 500

    @flask_app.route('/api/batch-call', methods=['POST'])
    def batch_call():
        data = request.json or {}
        phones = data.get('phones', [])
        results = []
        for phone in phones:
            try:
                call_id = call_manager.initiate_call(phone)
                results.append({'phone': phone, 'call_id': call_id, 'status': 'initiated'})
            except Exception as e:
                results.append({'phone': phone, 'error': str(e)})
        return jsonify({
            'results': results,
            'total': len(phones),
            'successful': sum(1 for r in results if 'call_id' in r)
        })

    @flask_app.route('/api/conversations')
    def get_conversations():
        calls = call_manager.get_all_calls()
        return jsonify({'conversations': calls, 'total': len(calls)})

    @flask_app.route('/api/conversation/<call_id>')
    def get_conversation(call_id):
        call = call_manager.get_call(call_id)
        if not call:
            return jsonify({'error': 'Not found'}), 404
        return jsonify(call)

    @flask_app.route('/api/appointments')
    def get_appointments():
        appointments = call_manager.get_all_appointments()
        confirmed = [a for a in appointments if a.get('status') == 'confirmed']
        callbacks = [a for a in appointments if a.get('status') == 'callback_requested']
        return jsonify({
            'appointments': appointments,
            'confirmed': confirmed,
            'callbacks': callbacks,
            'total': len(appointments)
        })

    @flask_app.route('/api/stats')
    def get_stats():
        return jsonify(call_manager.get_stats())

    return flask_app


# ============================================================================
# Main
# ============================================================================
config = Config()
call_manager = CallManager(config)
app = create_app(call_manager)

_audiosocket_started = False
_audiosocket_lock = threading.Lock()


def ensure_audiosocket_started():
    global _audiosocket_started
    with _audiosocket_lock:
        if not _audiosocket_started:
            Path(config.asterisk_sounds_dir).mkdir(parents=True, exist_ok=True)
            try:
                os.chmod(config.asterisk_sounds_dir, 0o777)
            except OSError:
                pass

            server = AudioSocketServer(config, call_manager)
            thread = threading.Thread(target=server.start, daemon=True)
            thread.start()
            _audiosocket_started = True
            logger.info(f"🎧 AudioSocket server started on port {config.audiosocket_port}")


ensure_audiosocket_started()


if __name__ == '__main__':
    print("AI Caller (AudioSocket) запущен!")
    print(f"API: http://0.0.0.0:5000")
    print(f"AudioSocket: порт {config.audiosocket_port}")

    app.run(host='0.0.0.0', port=5000, debug=False)
