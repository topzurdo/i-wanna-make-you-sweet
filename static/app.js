// API Base URL
const API_BASE = '';

// Utility functions
function showNotification(message, type = 'info') {
    const colors = {
        success: 'bg-green-600',
        error: 'bg-red-600',
        info: 'bg-blue-600',
        warning: 'bg-yellow-600'
    };

    const notification = document.createElement('div');
    notification.className = `fixed top-4 right-4 ${colors[type]} text-white px-6 py-3 rounded-lg shadow-lg z-50 flex items-center space-x-2`;
    notification.innerHTML = `
        <span>${message}</span>
        <button onclick="this.parentElement.remove()" class="ml-4 text-white hover:text-gray-200">✕</button>
    `;
    document.body.appendChild(notification);

    setTimeout(() => {
        notification.remove();
    }, 5000);
}

function formatPhone(phone) {
    return phone.replace(/(\d{1})(\d{3})(\d{3})(\d{2})(\d{2})/, '+$1 ($2) $3-$4-$5');
}

function formatDate(dateString) {
    if (!dateString) return 'Не указано';
    const date = new Date(dateString);
    return date.toLocaleString('ru-RU');
}

// Load statistics
async function loadStats() {
    try {
        const response = await fetch(`${API_BASE}/api/stats`);
        const data = await response.json();

        document.getElementById('stat-total-calls').textContent = data.total_calls || 0;
        document.getElementById('stat-completed').textContent = data.completed_calls || 0;
        document.getElementById('stat-active').textContent = data.active_calls || 0;
        document.getElementById('stat-appointments').textContent = data.total_appointments || data.confirmed_appointments || 0;
    } catch (error) {
        console.error('Error loading stats:', error);
    }
}

// Make single call
async function makeCall() {
    const phoneInput = document.getElementById('phone-input');
    const phone = phoneInput.value.trim();
    const callBtn = document.getElementById('call-btn');
    const statusDiv = document.getElementById('call-status');

    if (!phone) {
        showNotification('Введите номер телефона', 'error');
        return;
    }

    // Validate phone format
    const phoneRegex = /^[78]\d{10}$/;
    if (!phoneRegex.test(phone)) {
        showNotification('Неверный формат номера. Используйте формат: 79991234567', 'error');
        return;
    }

    callBtn.disabled = true;
    callBtn.innerHTML = '<span>⏳</span><span>Звоню...</span>';
    statusDiv.className = 'p-4 bg-blue-900/30 rounded-lg border border-blue-800';
    statusDiv.innerHTML = '<p class="text-blue-300">Инициирование звонка...</p>';
    statusDiv.classList.remove('hidden');

    try {
        const response = await fetch(`${API_BASE}/api/call-client`, {
            method: 'POST',
            headers: {
                'Content-Type': 'application/json'
            },
            body: JSON.stringify({ phone: phone })
        });

        const data = await response.json();

        if (response.ok) {
            showNotification(`Звонок инициирован на ${formatPhone(phone)}`, 'success');
            statusDiv.innerHTML = `
                <p class="text-green-300">✓ Звонок поставлен в очередь</p>
                <p class="text-sm text-gray-400 mt-2">ID: ${data.call_id}</p>
            `;
            phoneInput.value = '';
            setTimeout(() => {
                loadStats();
                loadConversations();
            }, 1000);
        } else {
            showNotification(data.error || 'Ошибка при инициировании звонка', 'error');
            statusDiv.innerHTML = `<p class="text-red-300">✗ ${data.error || 'Ошибка'}</p>`;
        }
    } catch (error) {
        showNotification('Ошибка соединения с сервером', 'error');
        statusDiv.innerHTML = `<p class="text-red-300">✗ Ошибка соединения</p>`;
        console.error('Error:', error);
    } finally {
        callBtn.disabled = false;
        callBtn.innerHTML = '<span>📞</span><span>Позвонить</span>';
    }
}

// Make batch call
async function makeBatchCall() {
    const phonesInput = document.getElementById('phones-input');
    const phonesText = phonesInput.value.trim();
    const batchBtn = document.getElementById('batch-call-btn');
    const statusDiv = document.getElementById('batch-status');

    if (!phonesText) {
        showNotification('Введите номера телефонов', 'error');
        return;
    }

    const phones = phonesText.split('\n')
        .map(p => p.trim())
        .filter(p => p.length > 0);

    if (phones.length === 0) {
        showNotification('Введите хотя бы один номер', 'error');
        return;
    }

    // Validate phones
    const phoneRegex = /^[78]\d{10}$/;
    const invalidPhones = phones.filter(p => !phoneRegex.test(p));
    if (invalidPhones.length > 0) {
        showNotification(`Неверный формат номеров: ${invalidPhones.join(', ')}`, 'error');
        return;
    }

    batchBtn.disabled = true;
    batchBtn.innerHTML = '<span>⏳</span><span>Обработка...</span>';
    statusDiv.className = 'p-4 bg-purple-900/30 rounded-lg border border-purple-800';
    statusDiv.innerHTML = `<p class="text-purple-300">Инициирование ${phones.length} звонков...</p>`;
    statusDiv.classList.remove('hidden');

    try {
        const response = await fetch(`${API_BASE}/api/batch-call`, {
            method: 'POST',
            headers: {
                'Content-Type': 'application/json'
            },
            body: JSON.stringify({ phones: phones })
        });

        const data = await response.json();

        if (response.ok) {
            const successful = data.successful || 0;
            const total = data.total || 0;
            showNotification(`Инициировано ${successful} из ${total} звонков`, 'success');
            statusDiv.innerHTML = `
                <p class="text-green-300">✓ Обработка завершена</p>
                <p class="text-sm text-gray-400 mt-2">Успешно: ${successful} / Всего: ${total}</p>
            `;
            phonesInput.value = '';
            setTimeout(() => {
                loadStats();
                loadConversations();
            }, 1000);
        } else {
            showNotification(data.error || 'Ошибка при массовом обзвоне', 'error');
            statusDiv.innerHTML = `<p class="text-red-300">✗ ${data.error || 'Ошибка'}</p>`;
        }
    } catch (error) {
        showNotification('Ошибка соединения с сервером', 'error');
        statusDiv.innerHTML = `<p class="text-red-300">✗ Ошибка соединения</p>`;
        console.error('Error:', error);
    } finally {
        batchBtn.disabled = false;
        batchBtn.innerHTML = '<span>📋</span><span>Начать массовый обзвон</span>';
    }
}

// Load appointments
async function loadAppointments() {
    const listDiv = document.getElementById('appointments-list');

    try {
        const response = await fetch(`${API_BASE}/api/appointments`);
        const data = await response.json();

        const appointments = data.appointments || [];

        if (appointments.length === 0) {
            listDiv.innerHTML = '<p class="text-gray-500 text-center py-8">Нет записей</p>';
            return;
        }

        listDiv.innerHTML = appointments.map(apt => `
            <div class="bg-dark-blue p-4 rounded-lg border border-blue-800">
                <div class="flex items-start justify-between mb-2">
                    <div>
                        <p class="font-semibold text-white">${apt.patient_name || 'Не указано'}</p>
                        <p class="text-sm text-gray-400">${formatPhone(apt.phone)}</p>
                    </div>
                    <span class="text-xs bg-green-600 text-white px-2 py-1 rounded">Подтверждено</span>
                </div>
                <div class="text-sm text-gray-300 space-y-1">
                    <p>📅 ${apt.appointment_date || 'Не указано'}</p>
                    <p>🕐 ${apt.appointment_time || 'Не указано'}</p>
                    <p class="text-xs text-gray-500 mt-2">${formatDate(apt.created_at)}</p>
                </div>
            </div>
        `).join('');
    } catch (error) {
        console.error('Error loading appointments:', error);
        listDiv.innerHTML = '<p class="text-red-500 text-center py-8">Ошибка загрузки</p>';
    }
}

// Load conversations
async function loadConversations() {
    const listDiv = document.getElementById('conversations-list');

    try {
        const response = await fetch(`${API_BASE}/api/conversations`);
        const data = await response.json();

        const conversations = Object.entries(data.conversations || {})
            .map(([id, conv]) => ({ id, ...conv }))
            .sort((a, b) => {
                const dateA = new Date(a.history?.[0]?.timestamp || 0);
                const dateB = new Date(b.history?.[0]?.timestamp || 0);
                return dateB - dateA;
            })
            .slice(0, 10); // Show last 10

        if (conversations.length === 0) {
            listDiv.innerHTML = '<p class="text-gray-500 text-center py-8">Нет звонков</p>';
            return;
        }

        listDiv.innerHTML = conversations.map(conv => {
            const statusColors = {
                'started': 'bg-yellow-600',
                'completed': 'bg-green-600',
                'failed': 'bg-red-600'
            };
            const statusText = {
                'started': 'В процессе',
                'completed': 'Завершён',
                'failed': 'Ошибка'
            };

            return `
                <div class="bg-dark-blue p-4 rounded-lg border border-blue-800 hover:border-blue-600 transition cursor-pointer" onclick="viewConversation('${conv.id}')">
                    <div class="flex items-start justify-between mb-2">
                        <div>
                            <p class="font-semibold text-white">${formatPhone(conv.phone || 'Неизвестно')}</p>
                            <p class="text-xs text-gray-400">ID: ${conv.id.substring(0, 8)}...</p>
                        </div>
                        <span class="text-xs ${statusColors[conv.status] || 'bg-gray-600'} text-white px-2 py-1 rounded">
                            ${statusText[conv.status] || conv.status}
                        </span>
                    </div>
                    <div class="text-sm text-gray-300">
                        <p>Сообщений: ${conv.history?.length || 0}</p>
                    </div>
                </div>
            `;
        }).join('');
    } catch (error) {
        console.error('Error loading conversations:', error);
        listDiv.innerHTML = '<p class="text-red-500 text-center py-8">Ошибка загрузки</p>';
    }
}

// View conversation details
async function viewConversation(callId) {
    try {
        const response = await fetch(`${API_BASE}/api/conversation/${callId}`);
        const data = await response.json();

        if (response.ok) {
            const messages = data.history || [];
            const messagesHtml = messages.map(msg => `
                <div class="mb-4 ${msg.role === 'assistant' ? 'text-left' : 'text-right'}">
                    <div class="inline-block max-w-xs lg:max-w-md px-4 py-2 rounded-lg ${
                        msg.role === 'assistant'
                            ? 'bg-blue-600 text-white'
                            : 'bg-gray-700 text-white'
                    }">
                        <p class="text-sm">${msg.content}</p>
                    </div>
                </div>
            `).join('');

            const modal = document.createElement('div');
            modal.className = 'fixed inset-0 bg-black bg-opacity-50 flex items-center justify-center z-50';
            modal.innerHTML = `
                <div class="bg-dark-blue-light rounded-lg p-6 max-w-2xl w-full mx-4 max-h-[80vh] overflow-y-auto border border-blue-800">
                    <div class="flex items-center justify-between mb-4">
                        <h3 class="text-2xl font-bold text-white">Разговор ${callId.substring(0, 8)}</h3>
                        <button onclick="this.closest('.fixed').remove()" class="text-gray-400 hover:text-white">✕</button>
                    </div>
                    <div class="mb-4">
                        <p class="text-gray-300">Телефон: ${formatPhone(data.phone)}</p>
                        <p class="text-gray-300">Статус: ${data.status}</p>
                    </div>
                    <div class="border-t border-blue-800 pt-4">
                        ${messagesHtml || '<p class="text-gray-500">Нет сообщений</p>'}
                    </div>
                </div>
            `;
            document.body.appendChild(modal);

            // Close on outside click
            modal.addEventListener('click', (e) => {
                if (e.target === modal) {
                    modal.remove();
                }
            });
        } else {
            showNotification('Ошибка загрузки разговора', 'error');
        }
    } catch (error) {
        console.error('Error loading conversation:', error);
        showNotification('Ошибка загрузки разговора', 'error');
    }
}

// Check health
async function checkHealth() {
    try {
        const response = await fetch(`${API_BASE}/health`);
        const data = await response.json();

        if (data.status === 'ok') {
            showNotification('Система работает нормально', 'success');
            document.getElementById('system-status').textContent = 'Онлайн';
        }
    } catch (error) {
        showNotification('Система недоступна', 'error');
        document.getElementById('system-status').textContent = 'Офлайн';
    }
}

// Enter key handlers
document.addEventListener('DOMContentLoaded', () => {
    document.getElementById('phone-input').addEventListener('keypress', (e) => {
        if (e.key === 'Enter') {
            makeCall();
        }
    });

    // Auto-refresh
    loadStats();
    loadAppointments();
    loadConversations();

    setInterval(() => {
        loadStats();
    }, 30000); // Update stats every 30 seconds

    setInterval(() => {
        loadConversations();
    }, 10000); // Update conversations every 10 seconds
});
