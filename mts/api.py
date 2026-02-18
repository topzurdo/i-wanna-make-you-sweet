from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import JSONResponse, HTMLResponse, FileResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
import asyncio
import os
import subprocess
import threading
from pathlib import Path

from mts.core import (
    run_coro_sync,
    active_sessions,
    gemini_key_manager,
    intelligence_orchestrator,
    knowledge_db,
    rag_engine,
    RECORDINGS_WEB_DIR,
)


def build_app(call_manager, config, bitrix_client):
    app = FastAPI()
    templates = Jinja2Templates(directory="templates")
    app.mount("/static", StaticFiles(directory="static"), name="static")

    @app.get("/", response_class=HTMLResponse)
    async def index(request: Request):
        return templates.TemplateResponse("index.html", {"request": request})

    @app.get("/admin", response_class=HTMLResponse)
    async def admin_panel(request: Request):
        return templates.TemplateResponse("admin.html", {"request": request})

    @app.get("/health")
    async def health():
        return {
            "status": "ok",
            "service": "AI Dental Caller (Async)",
            "active_sessions": active_sessions.get_active_count(),
            "max_concurrent_calls": 10000,
        }

    @app.post("/api/call-client")
    async def api_call_client(payload: dict):
        phone = payload.get("phone")
        if not phone:
            raise HTTPException(status_code=400, detail="Phone required")
        try:
            call_id = await call_manager.initiate_call(phone)
            return {"success": True, "call_id": call_id, "phone": phone}
        except RuntimeError as e:
            raise HTTPException(status_code=429, detail=str(e))
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

    @app.get("/api/conversations")
    async def get_conversations():
        calls = call_manager.get_all_calls()
        return {"conversations": calls, "total": len(calls)}

    @app.get("/api/appointments")
    async def get_appointments():
        appointments = call_manager.get_all_appointments()
        return {"appointments": appointments, "total": len(appointments)}

    @app.get("/api/stats")
    async def get_stats():
        stats = call_manager.get_stats()
        stats["active_sessions"] = active_sessions.get_active_count()
        return stats

    @app.get("/api/admin/system-status")
    async def admin_system_status():
        status = {
            "api_server": True,
            "fastagi_server": True,
            "deepgram_configured": bool(config.deepgram_api_key),
            "gemini_configured": bool(gemini_key_manager.get_current_key()),
            "elevenlabs_configured": bool(config.elevenlabs_api_key),
            "ai_provider": config.ai_provider,
            "asterisk_host": config.asterisk_host,
            "clinic_name": config.clinic_name,
            "admin_name": config.admin_name,
            "bitrix_enabled": config.bitrix_enabled,
            "bitrix_url": config.bitrix_mock_url,
            "active_sessions": active_sessions.get_active_count(),
            "max_concurrent_calls": 10000,
            "gemini_keys": gemini_key_manager.get_status(),
        }

        try:
            import socket
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(2)
            result = sock.connect_ex((config.asterisk_host, config.ami_port))
            sock.close()
            status["asterisk_ami"] = result == 0
        except Exception:
            status["asterisk_ami"] = False

        if bitrix_client:
            try:
                status["bitrix_available"] = await bitrix_client.is_available()
            except Exception:
                status["bitrix_available"] = False

        return status

    @app.get("/api/admin/gemini-keys")
    async def admin_gemini_keys_status():
        return gemini_key_manager.get_status()

    @app.post("/api/admin/gemini-keys/rotate")
    async def admin_rotate_gemini_key(payload: dict):
        reason = payload.get("reason", "manual_rotation")
        rotated = await gemini_key_manager.rotate_key(reason=reason)
        if rotated:
            return {
                "success": True,
                "message": f"Rotated to key #{gemini_key_manager.get_current_index()}",
                "status": gemini_key_manager.get_status(),
            }
        return JSONResponse(
            status_code=400,
            content={
                "success": False,
                "message": "Cannot rotate - no available keys",
                "status": gemini_key_manager.get_status(),
            },
        )

    @app.get("/api/admin/config")
    async def admin_get_config():
        return {
            "clinic_name": config.clinic_name,
            "admin_name": config.admin_name,
            "ai_provider": config.ai_provider,
            "max_dialog_turns": config.max_dialog_turns,
            "record_silence_timeout": config.record_silence_timeout,
            "max_record_time": config.max_record_time,
            "asterisk_host": config.asterisk_host,
            "deepgram_configured": bool(config.deepgram_api_key),
            "gemini_configured": bool(config.google_api_key),
            "elevenlabs_configured": bool(config.elevenlabs_api_key),
            "vercel_proxy_configured": bool(config.vercel_proxy_url),
        }

    @app.post("/api/admin/config")
    async def admin_update_config(payload: dict):
        if "ai_provider" in payload:
            config.ai_provider = payload["ai_provider"]
        if "clinic_name" in payload:
            config.clinic_name = payload["clinic_name"]
        if "admin_name" in payload:
            config.admin_name = payload["admin_name"]
        if "max_dialog_turns" in payload:
            config.max_dialog_turns = int(payload["max_dialog_turns"])
        return {"success": True, "message": "Config updated"}

    @app.get("/api/admin/calls/active")
    async def admin_active_calls():
        all_calls = call_manager.get_all_calls()
        active = {
            k: v
            for k, v in all_calls.items()
            if v.get("status") in ("in_progress", "initiated", "prepared")
        }
        return {"active_calls": active, "count": len(active)}

    @app.get("/api/admin/calls/history")
    async def admin_calls_history(status: str | None = None, limit: int = 50):
        all_calls = call_manager.get_all_calls()
        if status:
            filtered = {k: v for k, v in all_calls.items() if v.get("status") == status}
        else:
            filtered = all_calls
        sorted_calls = sorted(
            filtered.items(), key=lambda x: x[1].get("created_at", ""), reverse=True
        )[:limit]
        return {
            "calls": dict(sorted_calls),
            "total": len(filtered),
            "showing": len(sorted_calls),
        }

    @app.get("/api/admin/call/{call_id}/details")
    async def admin_call_details(call_id: str):
        call = await call_manager.get_call(call_id)
        if not call:
            raise HTTPException(status_code=404, detail="Call not found")
        history = call.get("history", [])
        transcript = []
        for msg in history:
            role = "Bot" if msg.get("role") == "assistant" else "Client"
            transcript.append(f"{role}: {msg.get('content', '')}")
        call["formatted_transcript"] = "\n".join(transcript)
        return call

    @app.post("/api/admin/test-call")
    async def admin_test_call(payload: dict):
        phone = payload.get("phone")
        if not phone:
            raise HTTPException(status_code=400, detail="Phone number required")
        try:
            call_id = await call_manager.initiate_call(phone)
            return {
                "success": True,
                "call_id": call_id,
                "message": f"Test call initiated to {phone}",
            }
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

    @app.post("/api/admin/simulation/run")
    async def admin_run_simulation(payload: dict):
        turns = payload.get("turns", 5)
        mode = payload.get("mode", "gemini-live")

        def run_sim():
            try:
                subprocess.run(
                    [
                        "python",
                        "/app/tests/simulate_dialog.py",
                        "--mode",
                        mode,
                        "--turns",
                        str(turns),
                    ],
                    capture_output=True,
                    text=True,
                    timeout=300,
                )
            except Exception:
                pass

        thread = threading.Thread(target=run_sim)
        thread.start()
        return {"success": True, "message": "Simulation started"}

    @app.get("/api/recordings")
    async def get_recordings():
        recordings = []
        if os.path.exists(RECORDINGS_WEB_DIR):
            for filename in os.listdir(RECORDINGS_WEB_DIR):
                if filename.endswith(".mp3"):
                    call_id = filename.replace(".mp3", "")
                    filepath = os.path.join(RECORDINGS_WEB_DIR, filename)
                    recordings.append(
                        {
                            "call_id": call_id,
                            "filename": filename,
                            "size": os.path.getsize(filepath),
                            "url": f"/recordings/{filename}",
                        }
                    )
        return {"recordings": recordings}

    @app.get("/recordings/{filename}")
    async def serve_recording(filename: str):
        filepath = os.path.join(RECORDINGS_WEB_DIR, filename)
        if not os.path.exists(filepath):
            raise HTTPException(status_code=404, detail="Not found")
        return FileResponse(filepath)

    @app.get("/api/intelligence/insights")
    async def ai_insights():
        return intelligence_orchestrator.get_insights_summary()

    @app.get("/api/intelligence/call/{call_id}/analytics")
    async def ai_call_analytics(call_id: str):
        call_data = await call_manager.get_call(call_id)
        if not call_data:
            raise HTTPException(status_code=404, detail="Call not found")
        analytics = call_data.get("ai_analytics", {})
        if not analytics:
            raise HTTPException(status_code=404, detail="No AI analytics available")
        return {
            "call_id": call_id,
            "analytics": analytics,
            "insights": {
                "lead_quality": "High"
                if analytics.get("lead_quality_score", 0) >= 70
                else "Medium"
                if analytics.get("lead_quality_score", 0) >= 40
                else "Low",
                "conversion_likely": analytics.get("conversion_probability", 0) >= 0.6,
                "requires_attention": analytics.get("sentiment_score", 0) < -0.3
                or len(analytics.get("objections", [])) > 2,
                "competitor_threat": len(analytics.get("competitor_mentions", [])) > 0,
            },
        }

    @app.get("/api/intelligence/prompt-recommendations")
    async def ai_prompt_recommendations():
        recommendations = intelligence_orchestrator.get_prompt_recommendations()
        return {
            "has_recommendations": bool(recommendations),
            "recommendations": recommendations,
            "based_on_calls": len(
                intelligence_orchestrator.prompt_optimizer.successful_patterns
            ),
        }

    @app.post("/api/intelligence/handle-objection")
    async def ai_handle_objection(payload: dict):
        objection = payload.get("objection", "")
        if not objection:
            raise HTTPException(status_code=400, detail="Objection text required")
        counter_argument = intelligence_orchestrator.handle_competitor_objection(
            objection
        )
        return {"objection": objection, "counter_argument": counter_argument}

    @app.get("/api/intelligence/lead-priorities")
    async def ai_lead_priorities():
        all_calls = call_manager.get_all_calls()
        callback_leads = []
        for call_id, call_data in all_calls.items():
            if call_data.get("next_action") == "callback_tomorrow":
                analytics = call_data.get("ai_analytics", {})
                callback_leads.append(
                    {
                        "call_id": call_id,
                        "phone": call_data.get("phone"),
                        "lead_score": analytics.get("lead_quality_score", 0),
                        "conversion_probability": analytics.get(
                            "conversion_probability", 0
                        ),
                        "optimal_callback_time": analytics.get("optimal_callback_time"),
                        "urgency": analytics.get("urgency_level", "normal"),
                        "personality": analytics.get("personality_type", "unknown"),
                    }
                )
        callback_leads.sort(
            key=lambda x: (
                1 if x["urgency"] == "urgent" else 0,
                -x["lead_score"],
                -x["conversion_probability"],
            ),
            reverse=True,
        )
        return {
            "total_callbacks_needed": len(callback_leads),
            "prioritized_leads": callback_leads[:20],
        }

    @app.get("/api/intelligence/dashboard")
    async def ai_dashboard():
        insights = intelligence_orchestrator.get_insights_summary()
        recommendations = intelligence_orchestrator.get_prompt_recommendations()
        stats = call_manager.get_stats()

        all_calls = call_manager.get_all_calls()
        problem_calls = []
        for call_id, call_data in all_calls.items():
            analytics = call_data.get("ai_analytics", {})
            if analytics:
                sentiment = analytics.get("sentiment_score", 0)
                if sentiment < -0.3 or len(analytics.get("objections", [])) > 2:
                    problem_calls.append(
                        {
                            "call_id": call_id,
                            "phone": call_data.get("phone"),
                            "sentiment": sentiment,
                            "objections_count": len(analytics.get("objections", [])),
                            "status": call_data.get("status"),
                        }
                    )

        return {
            "summary": insights,
            "stats": stats,
            "prompt_recommendations": {
                "available": bool(recommendations),
                "text": recommendations,
            },
            "problem_calls": problem_calls[:10],
            "active_sessions": active_sessions.get_active_count(),
        }

    @app.get("/api/knowledge/stats")
    async def knowledge_stats():
        stats = knowledge_db.get_stats()
        return stats

    @app.post("/api/knowledge/search")
    async def knowledge_search(payload: dict):
        query = payload.get("query", "")
        category = payload.get("category")
        limit = payload.get("limit", 5)
        if not query:
            raise HTTPException(status_code=400, detail="Query required")
        results = knowledge_db.search_knowledge(query, category, limit)
        return {
            "query": query,
            "results": [
                {
                    "id": r.id,
                    "category": r.category,
                    "question": r.question,
                    "answer": r.answer,
                    "effectiveness_score": r.effectiveness_score,
                    "usage_count": r.usage_count,
                    "success_rate": r.success_rate,
                    "tags": r.tags_list,
                }
                for r in results
            ],
            "total": len(results),
        }

    @app.get("/api/knowledge/patterns/best")
    async def knowledge_best_patterns(type: str | None = None, limit: int = 10):
        patterns = knowledge_db.get_best_patterns(type, limit)
        return {"patterns": patterns, "total": len(patterns)}

    @app.post("/api/knowledge/suggest")
    async def knowledge_suggest_response(payload: dict):
        user_message = payload.get("message", "")
        context = payload.get("context", {})
        if not user_message:
            raise HTTPException(status_code=400, detail="Message required")
        suggested = rag_engine.get_suggested_response(user_message, context)
        if suggested:
            return {"has_suggestion": True, "suggested_response": suggested}
        return {"has_suggestion": False, "message": "No relevant knowledge found"}

    @app.get("/api/knowledge/export")
    async def knowledge_export():
        cursor = knowledge_db.conn.cursor()
        cursor.execute(
            """
            SELECT category, question, answer, context, effectiveness_score,
                   usage_count, success_rate, tags
            FROM knowledge
            ORDER BY effectiveness_score DESC, usage_count DESC
        """
        )
        entries = []
        for row in cursor.fetchall():
            entries.append(
                {
                    "category": row["category"],
                    "question": row["question"],
                    "answer": row["answer"],
                    "context": row["context"],
                    "effectiveness_score": row["effectiveness_score"],
                    "usage_count": row["usage_count"],
                    "success_rate": row["success_rate"],
                    "tags": row["tags"],
                }
            )
        return {
            "knowledge_base": entries,
            "total": len(entries),
            "exported_at": __import__("datetime").datetime.now().isoformat(),
        }

    @app.post("/api/knowledge/import")
    async def knowledge_import(payload: dict):
        entries = payload.get("knowledge_base", [])
        if not entries:
            raise HTTPException(status_code=400, detail="No entries to import")
        imported = 0
        for entry_data in entries:
            try:
                from knowledge_base import KnowledgeEntry

                entry = KnowledgeEntry(
                    category=entry_data.get("category", "general"),
                    question=entry_data.get("question", ""),
                    answer=entry_data.get("answer", ""),
                    context=entry_data.get("context", ""),
                    effectiveness_score=entry_data.get("effectiveness_score", 0.5),
                    tags=entry_data.get("tags", ""),
                )
                knowledge_db.add_knowledge(entry)
                imported += 1
            except Exception:
                pass

        return {"success": True, "imported": imported, "total": len(entries)}

    return app
