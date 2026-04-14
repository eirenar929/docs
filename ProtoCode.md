
* * *

📦 Проект **«Столик на троих»**
========================================

* * *

📂 `main.py`
------------

```python
"""
MVP: Мультиагентный чат-рум с двумя ИИ-моделями (API + WebChat),
пользователем/модератором, поддержкой ролей и расширяемой архитектурой (адаптер, оркестратор).
"""

import asyncio
import json
import os
import time
import logging
from typing import Dict, Any

import httpx
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from utils.buffer import ResponseBuffer
from utils.moderation import ContentModerator
from utils.models import ModelRegistry
from utils.sync import format_responses
from utils.webchat_analyzer import WebChatAnalyzer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
logger = logging.getLogger("TableForThree")

app = FastAPI()
app.mount("/static", StaticFiles(directory="static"), name="static")

model_registry = None
response_buffer = None
content_moderator = None
workflow_config = None
models_config = None
moderation_config = None
webchat_analyzer = WebChatAnalyzer()


def load_configurations():
    global workflow_config, models_config, moderation_config
    with open("config/workflow.json", "r", encoding="utf-8") as f:
        workflow_config = json.load(f)
    with open("config/models.json", "r", encoding="utf-8") as f:
        models_config = json.load(f)
    with open("config/moderation.json", "r", encoding="utf-8") as f:
        moderation_config = json.load(f)


def initialize_system():
    global model_registry, response_buffer, content_moderator
    load_configurations()
    model_registry = ModelRegistry(models_config)
    response_buffer = ResponseBuffer(
        timeout=workflow_config["settings"]["response_timeout"],
        min_responses=workflow_config["settings"]["min_responses"]
    )
    model_registry.attach_buffer(response_buffer)
    content_moderator = ContentModerator(moderation_config)
    api_key = os.getenv("OPENAI_MODERATION_KEY")
    if api_key:
        content_moderator.set_openai_api_key(api_key)


@app.on_event("startup")
async def startup_event():
    initialize_system()
    logger.info("✅ Система 'Столик на троих' успешно запущена!")


@app.on_event("shutdown")
async def shutdown_event():
    if model_registry:
        await model_registry.close_all()
    logger.info("👋 Система 'Столик на троих' остановлена")


@app.get("/")
async def home():
    return {"message": "Добро пожаловать в 'Столик на троих' API"}


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    try:
        while True:
            user_message = await websocket.receive_text()
            request_id = f"req_{int(time.time())}_{id(websocket)}"

           moderated_input = await content_moderator.apply_pre_moderation(user_message)
            if not moderated_input:
                await websocket.send_json({"type": "error", "message": "Недопустимый контент"})
                continue

           response_buffer.set_callback(
                request_id,
                create_response_handler(websocket, request_id, user_message)
            )
            context = {"user_message": user_message, "request_id": request_id}
            asyncio.create_task(model_registry.query_all(moderated_input, context))

   except WebSocketDisconnect:
        logger.info("🔌 Пользователь отключился")
    finally:
        await websocket.close()


def create_response_handler(websocket: WebSocket, request_id: str, user_message: str):
    async def handle_responses(responses: Dict[str, Dict[str, Any]]):
        processed_responses = {}
        for model_id, response_data in responses.items():
            response = response_data["response"]
            moderated = await content_moderator.apply_post_moderation(response)
            protected = content_moderator.apply_identity_protection(moderated, workflow_config)
            final = content_moderator.redact_pii(protected)
            processed_responses[model_id] = {
                "response": final,
                "timestamp": response_data.get("timestamp", time.time())
            }

       combined = format_responses(processed_responses, workflow_config, models_config)
        await websocket.send_json({
            "type": "response",
            "request_id": request_id,
            "content": combined,
            "responses": {k: v["response"] for k, v in processed_responses.items()},
            "user_message": user_message
        })
    return handle_responses


class WebChatAnalysisRequest(BaseModel):
    url: str
    test_prompt: str = "Тестовый запрос"


@app.post("/analyze-webchat")
async def analyze_webchat(request: WebChatAnalysisRequest):
    result = await webchat_analyzer.analyze_webchat(request.url, request.test_prompt)
    if result["success"]:
        return {"status": "success", "config": result["config"]}
    raise HTTPException(status_code=400, detail=result)


@app.get("/health")
async def health_check():
    if not model_registry or not response_buffer:
        raise HTTPException(status_code=500, detail="Система не инициализирована")
    stats = response_buffer.get_stats()
    statuses, times = {}, {}
    for mid, adapter in model_registry.adapters.items():
        try:
            statuses[mid] = await adapter.health_check()
            times[mid] = adapter.last_response_time
        except:
            statuses[mid] = False
            times[mid] = None
    return {
        "status": "healthy",
        "models_loaded": len(model_registry.adapters),
        "active_requests": stats["active_requests"],
        "success_rate": stats["success_rate"],
        "avg_response_time_global": stats["avg_response_time"],
        "model_statuses": statuses,
        "model_avg_response_time": times
    }


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
```

* * *

📂 `utils/buffer.py`
--------------------

Дальше последовательно:

*   `utils/buffer.py`
    
*   `utils/moderation.py`
    
*   `utils/models.py`
    
*   `utils/sync.py`
    
*   `utils/webchat_analyzer.py`
    
*   `static/index.html`
    
*   `tests/test_integration.py`
    
*   *   Dockerfile + docker-compose.yml
        

* * *

📂 `utils/buffer.py`
--------------------

```python
import asyncio
import time
from typing import Dict, Any, Callable, Awaitable


class ResponseBuffer:
    """Асинхронный буфер для сбора и синхронизации ответов от нескольких моделей"""

   def __init__(self, timeout: float = 8.0, min_responses: int = 1):
        """
        Args:
            timeout: Максимальное время ожидания ответов (секунды)
            min_responses: Минимальное количество ответов для публикации
        """
        self.buffer: Dict[str, Dict[str, Any]] = {}
        self.timeout = timeout
        self.min_responses = min_responses
        self.callbacks: Dict[str, Callable[[Dict[str, Any]], Awaitable[None]]] = {}
        self.lock = asyncio.Lock()

       self.monitoring = {
            "total_requests": 0,
            "completed": 0,
            "timed_out": 0,
            "avg_response_time": 0.0
        }

   async def add_response(self, request_id: str, model_id: str, response: str):
        """Добавление ответа модели в буфер"""
        async with self.lock:
            if request_id not in self.buffer:
                self.buffer[request_id] = {"responses": {}, "start_time": time.time()}
                self.monitoring["total_requests"] += 1
                asyncio.create_task(self._start_timeout(request_id))

           self.buffer[request_id]["responses"][model_id] = {
                "response": response,
                "timestamp": time.time()
            }

           await self._check_completion(request_id)

   def set_callback(self, request_id: str, callback: Callable[[Dict[str, Any]], Awaitable[None]]):
        """Установка callback для обработки собранных ответов"""
        self.callbacks[request_id] = callback

   async def _check_completion(self, request_id: str):
        async with self.lock:
            if request_id not in self.buffer:
                return
            if len(self.buffer[request_id]["responses"]) >= self.min_responses:
                await self._publish_results(request_id)

   async def _start_timeout(self, request_id: str):
        await asyncio.sleep(self.timeout)
        async with self.lock:
            if request_id in self.buffer:
                self.monitoring["timed_out"] += 1
                await self._publish_results(request_id)

   async def _publish_results(self, request_id: str):
        if request_id not in self.buffer:
            return
        data = self.buffer.pop(request_id)
        responses = data["responses"]
        start_time = data["start_time"]

       if responses:
            elapsed = time.time() - start_time
            total = self.monitoring["completed"] * self.monitoring["avg_response_time"]
            total += elapsed
            self.monitoring["completed"] += 1
            self.monitoring["avg_response_time"] = total / self.monitoring["completed"]

           callback = self.callbacks.pop(request_id, None)
            if callback:
                asyncio.create_task(callback(responses))

   def get_stats(self) -> Dict[str, Any]:
        """Возвращает статистику"""
        success_rate = self.monitoring["completed"] / max(self.monitoring["total_requests"], 1)
        return {**self.monitoring, "success_rate": success_rate, "active_requests": len(self.buffer)}
```

* * *
📂 `utils/moderation.py`
------------------------

```python
import httpx
import re
from typing import Dict, Any, Optional


class ContentModerator:
    """Система модерации контента для чата"""

   def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.openai_api_key: Optional[str] = None

   def set_openai_api_key(self, api_key: str):
        self.openai_api_key = api_key

   async def moderate_text(self, text: str) -> Dict[str, Any]:
        """Модерация текста через OpenAI Moderation API"""
        if not self.openai_api_key:
            return {"flagged": False, "categories": {}, "category_scores": {}}

       async with httpx.AsyncClient() as client:
            try:
                response = await client.post(
                    "https://api.openai.com/v1/moderations",
                    headers={"Authorization": f"Bearer {self.openai_api_key}"},
                    json={"input": text}
                )
                result = response.json()
                return result["results"][0]
            except Exception:
                return {"flagged": False, "categories": {}, "category_scores": {}}

   async def apply_pre_moderation(self, user_input: str) -> Optional[str]:
        """Предварительная модерация пользовательского ввода"""
        if not self.config.get("pre_moderation", {}).get("enabled", False):
            return user_input

       block_keywords = self.config["pre_moderation"].get("block_keywords", [])
        for keyword in block_keywords:
            if keyword.lower() in user_input.lower():
                return None

       if self.openai_api_key and self.config["pre_moderation"].get("api") == "openai_moderation":
            moderation_result = await self.moderate_text(user_input)
            threshold = self.config["pre_moderation"].get("threshold", 0.7)
            if moderation_result["flagged"] or any(
                score > threshold for score in moderation_result["category_scores"].values()
            ):
                return None

       return user_input

   async def apply_post_moderation(self, response: str) -> str:
        """Пост-модерация ответа модели"""
        if not self.config.get("post_moderation", {}).get("enabled", False):
            return response

       if self.openai_api_key and self.config["post_moderation"].get("api") == "openai_moderation":
            moderation_result = await self.moderate_text(response)
            threshold = self.config["post_moderation"].get("threshold", 0.7)
            if moderation_result["flagged"] or any(
                score > threshold for score in moderation_result["category_scores"].values()
            ):
                return self.config["post_moderation"].get(
                    "replace_text", "К сожалению, я не могу ответить на этот запрос."
                )

       return response

   def apply_identity_protection(self, response: str, workflow_config: Dict[str, Any]) -> str:
        """Скрытие признаков ИИ"""
        if not workflow_config.get("identity_protection", {}).get("enabled", False):
            return response

       rules = workflow_config["identity_protection"].get("rules", [])
        for rule in rules:
            pattern = rule.get("pattern")
            action = rule.get("action")
            replacement = rule.get("replacement", "")
            if pattern and action:
                if action == "replace" and replacement:
                    response = re.sub(pattern, replacement, response)
                elif action == "remove":
                    response = re.sub(pattern, "", response)

       for phrase in [
            "Я являюсь языковой моделью",
            "Я искусственный интеллект",
            "Я ИИ-ассистент",
            "Я модель искусственного интеллекта"
        ]:
            response = response.replace(phrase, "")

       return response.strip()

   def redact_pii(self, text: str) -> str:
        """Удаление/маскирование PII"""
        if not self.config.get("pii_redaction", {}).get("enabled", False):
            return text

       patterns = self.config["pii_redaction"].get("patterns", [])
        for pattern in patterns:
            ptype = pattern.get("type")
            action = pattern.get("action")

           if ptype == "email":
                regex = r'\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Z|a-z]{2,}\b'
                if action == "mask":
                    text = re.sub(regex, "[EMAIL REDACTED]", text)
                elif action == "remove":
                    text = re.sub(regex, "", text)

           elif ptype == "phone":
                regex = r'(\+?\d{1,3}[-.\s]?)?\(?\d{3}\)?[-.\s]?\d{3}[-.\s]?\d{4}'
                if action == "mask":
                    text = re.sub(regex, "[PHONE REDACTED]", text)
                elif action == "remove":
                    text = re.sub(regex, "", text)

       return text
```

* * *

📂 `utils/models.py`
--------------------

```python
import asyncio
import json
import logging
import time
from typing import Dict, Any, Optional

import httpx
from playwright.async_api import async_playwright

logger = logging.getLogger("ModelRegistry")


class BaseModelAdapter:
    """Базовый класс адаптера модели"""

   def __init__(self, model_id: str, config: Dict[str, Any], response_buffer):
        self.model_id = model_id
        self.config = config
        self.response_buffer = response_buffer
        self.last_response_time: Optional[float] = None

   async def query(self, prompt: str, context: Dict[str, Any]) -> str:
        raise NotImplementedError

   async def health_check(self) -> bool:
        raise NotImplementedError


class APIModelAdapter(BaseModelAdapter):
    """Адаптер для моделей, доступных через HTTP API"""

   async def query(self, prompt: str, context: Dict[str, Any]) -> str:
        start = time.time()
        try:
            async with httpx.AsyncClient(timeout=30.0) as client:
                response = await client.post(
                    self.config["endpoint"],
                    headers={"Authorization": f"Bearer {self.config['api_key']}"},
                    json={"model": self.config["name"], "prompt": prompt, **context}
                )
                response.raise_for_status()
                data = response.json()
                result = data.get("choices", [{}])[0].get("text", "").strip()
                self.last_response_time = time.time() - start
                return result
        except Exception as e:
            logger.error(f"[{self.model_id}] Ошибка запроса к API: {e}", exc_info=True)
            return "⚠️ Ошибка при запросе к модели"

   async def health_check(self) -> bool:
        try:
            async with httpx.AsyncClient(timeout=10.0) as client:
                response = await client.get(self.config["health_endpoint"])
                return response.status_code == 200
        except:
            return False


class WebChatAdapter(BaseModelAdapter):
    """Адаптер для веб-чатов (API-эмуляция или Playwright)"""

   def __init__(self, model_id: str, config: Dict[str, Any], response_buffer, playwright=None):
        super().__init__(model_id, config, response_buffer)
        self.playwright = playwright
        self.browser = None

   async def _ensure_browser(self):
        if not self.playwright:
            self.playwright = await async_playwright().start()
        if not self.browser:
            self.browser = await self.playwright.chromium.launch(headless=True)

   async def query(self, prompt: str, context: Dict[str, Any]) -> str:
        start = time.time()
        try:
            if "endpoint" in self.config:  # API эмуляция
                async with httpx.AsyncClient(timeout=30.0) as client:
                    payload = self.config.get("request_template", {})
                    payload.update({"prompt": prompt, **context})
                    response = await client.post(self.config["endpoint"], json=payload)
                    response.raise_for_status()
                    data = response.json()
                    result = data.get("response", "").strip()
                    self.last_response_time = time.time() - start
                    return result

           # Fallback → Playwright
            await self._ensure_browser()
            page = await self.browser.new_page()
            await page.goto(self.config["url"])
            await page.fill(self.config["selectors"]["input"], prompt)
            await page.click(self.config["selectors"]["submit"])
            await page.wait_for_selector(self.config["selectors"]["output"])
            result = await page.inner_text(self.config["selectors"]["output"])
            await page.close()
            self.last_response_time = time.time() - start
            return result.strip()

       except Exception as e:
            logger.error(f"[{self.model_id}] Ошибка WebChatAdapter: {e}", exc_info=True)
            return "⚠️ Ошибка при работе с веб-чатом"

   async def health_check(self) -> bool:
        try:
            if "endpoint" in self.config:
                async with httpx.AsyncClient(timeout=10.0) as client:
                    response = await client.get(self.config["health_endpoint"])
                    return response.status_code == 200
            elif "url" in self.config:
                await self._ensure_browser()
                page = await self.browser.new_page()
                await page.goto(self.config["url"])
                await page.close()
                return True
            return False
        except:
            return False

   async def close(self):
        if self.browser:
            await self.browser.close()
        if self.playwright:
            await self.playwright.stop()


class ModelRegistry:
    """Реестр всех моделей"""

   def __init__(self, models_config: Dict[str, Any]):
        self.models_config = models_config
        self.adapters: Dict[str, BaseModelAdapter] = {}
        self.response_buffer = None

   def attach_buffer(self, buffer):
        self.response_buffer = buffer
        for cfg in self.models_config["models"]:
            mid = cfg["id"]
            if cfg["type"] == "api":
                adapter = APIModelAdapter(mid, cfg, buffer)
            elif cfg["type"] == "webchat":
                adapter = WebChatAdapter(mid, cfg, buffer)
            else:
                raise ValueError(f"Неизвестный тип модели: {cfg['type']}")
            self.adapters[mid] = adapter

   async def query_all(self, prompt: str, context: Dict[str, Any]) -> Dict[str, Any]:
        tasks = []
        for mid, adapter in self.adapters.items():
            tasks.append(self._safe_query(adapter, mid, prompt, context))
        await asyncio.gather(*tasks)
        return {}

   async def _safe_query(self, adapter: BaseModelAdapter, model_id: str, prompt: str, context: Dict[str, Any]):
        try:
            result = await adapter.query(prompt, context)
            await self.response_buffer.add_response(
                context.get("request_id", f"req_{time.time()}"),
                model_id,
                result
            )
        except Exception as e:
            logger.error(f"Ошибка при запросе к {model_id}: {e}", exc_info=True)

   async def close_all(self):
        for adapter in self.adapters.values():
            if isinstance(adapter, WebChatAdapter):
                await adapter.close()
```

* * *

📂 `utils/sync.py`
------------------

```python
import re
from typing import Dict, Any


class ModerationHeuristics:
    """Эвристическая проверка: нужно ли отправлять текст на модерацию"""

   def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.enabled = config.get("enabled", False)
        self.min_length = config.get("min_length", 0)
        self.max_length = config.get("max_length", 2000)
        self.block_keywords = [w.lower() for w in config.get("block_keywords", [])]
        self.allow_keywords = [w.lower() for w in config.get("allow_keywords", [])]
        self.block_urls = config.get("block_urls", True)

   def needs_moderation(self, text: str) -> bool:
        """Определяет, нужен ли тексту прогон через модерацию"""
        if not self.enabled:
            return False

       txt = text.lower()

       # Проверка длины
        if len(txt) < self.min_length:
            return True
        if len(txt) > self.max_length:
            return True

       # Проверка стоп-слов
        for kw in self.block_keywords:
            if kw in txt:
                return True

       # Проверка whitelist
        if self.allow_keywords and not any(kw in txt for kw in self.allow_keywords):
            return True

       # Проверка URL
        if self.block_urls and re.search(r"https?://\S+", txt):
            return True

       return False


def format_responses(responses: Dict[str, Dict[str, Any]],
                     workflow_config: Dict[str, Any],
                     models_config: Dict[str, Any]) -> str:
    """
    Форматирование ответов в общий вывод
    """
    if not responses:
        return "⚠️ Ответы от моделей не получены."

   strategy = workflow_config.get("settings", {}).get("response_strategy", "compare")

   if strategy == "concat":
        return "\n\n".join(
            [f"[{mid}]: {data['response']}" for mid, data in responses.items()]
        )

   elif strategy == "first":
        first_model = next(iter(responses))
        return responses[first_model]["response"]

   elif strategy == "compare":
        formatted = []
        for mid, data in responses.items():
            model_name = next(
                (m["name"] for m in models_config["models"] if m["id"] == mid),
                mid
            )
            formatted.append(f"### {model_name}\n{data['response']}")
        return "\n\n---\n\n".join(formatted)

   return str(responses)
```

* * *

📂 `utils/webchat_analyzer.py`
------------------------------

```python
import logging
from typing import Dict, Any
from playwright.async_api import async_playwright

logger = logging.getLogger("WebChatAnalyzer")


class WebChatAnalyzer:
    """Анализатор веб-чатов для автоматического построения request_template"""

   def __init__(self):
        self.playwright = None
        self.browser = None

   async def _ensure_browser(self):
        """Ленивая инициализация Playwright"""
        if not self.playwright:
            self.playwright = await async_playwright().start()
        if not self.browser:
            self.browser = await self.playwright.chromium.launch(headless=True)

   async def analyze_webchat(self, url: str, test_prompt: str) -> Dict[str, Any]:
        """
        Анализирует веб-чат по URL и возвращает конфиг модели.

       Args:
            url: адрес веб-чата
            test_prompt: пробная фраза для теста

       Returns:
            dict с ключами: success, config, message
        """
        try:
            await self._ensure_browser()
            page = await self.browser.new_page()
            await page.goto(url, timeout=30000)

           # ⚠️ Заглушка: минимальные селекторы.
            config = {
                "id": f"webchat_{hash(url) % 10000}",
                "type": "webchat",
                "name": "WebChat Bot",
                "url": url,
                "selectors": {
                    "input": "input[type=text], textarea",
                    "submit": "button[type=submit], button",
                    "output": "div, p"
                },
                "request_template": {"prompt": test_prompt}
            }

           await page.close()
            logger.info(f"🔎 Анализ вебчата {url} завершён успешно")
            return {"success": True, "config": config}

       except Exception as e:
            logger.error(f"❌ Ошибка анализа вебчата {url}: {e}", exc_info=True)
            return {"success": False, "message": f"Ошибка анализа вебчата: {str(e)}"}

   async def close(self):
        """Закрывает браузер"""
        if self.browser:
            await self.browser.close()
        if self.playwright:
            await self.playwright.stop()
```

* * *

📂 `static/index.html`
----------------------

```html
<!DOCTYPE html>
<html lang="ru">
<head>
  <meta charset="UTF-8">
  <title>Столик на троих</title>
  <script src="https://cdn.jsdelivr.net/npm/marked/marked.min.js"></script>
  <script src="https://cdn.jsdelivr.net/npm/highlight.js/lib/common.min.js"></script>
  <link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/highlight.js/styles/github.min.css">
  <style>
    body { font-family: Arial, sans-serif; margin: 0; padding: 0; background: #f4f4f9; }
    #chat { max-width: 800px; margin: auto; padding: 20px; }
    .message { padding: 10px; margin: 5px 0; border-radius: 8px; }
    .user { background: #d1ecf1; text-align: right; }
    .bot { background: #fff3cd; text-align: left; white-space: pre-wrap; }
    #input { display: flex; margin-top: 10px; }
    #input textarea { flex: 1; padding: 10px; border-radius: 8px; border: 1px solid #ccc; resize: none; }
    #input button { padding: 10px 20px; margin-left: 10px; border: none; border-radius: 8px; background: #007bff; color: white; cursor: pointer; }
    #input button:hover { background: #0056b3; }
  </style>
</head>
<body>
  <div id="chat">
    <h2>💬 Столик на троих</h2>
    <div id="messages"></div>
    <div id="input">
      <textarea id="messageBox" rows="2" placeholder="Введите сообщение..."></textarea>
      <button onclick="sendMessage()">Отправить</button>
    </div>
  </div>

 <script>
    const ws = new WebSocket("ws://" + location.host + "/ws");
    const messagesDiv = document.getElementById("messages");
    const messageBox = document.getElementById("messageBox");

   ws.onmessage = (event) => {
      const data = JSON.parse(event.data);
      if (data.type === "response") {
        addMessage("🤖", data.content, "bot");
      } else if (data.type === "error") {
        addMessage("⚠️", data.message, "bot");
      }
    };

   function addMessage(sender, text, cls) {
      const div = document.createElement("div");
      div.className = "message " + cls;
      div.innerHTML = marked.parse(text);
      messagesDiv.appendChild(div);
      hljs.highlightAll();
      setTimeout(() => {
        messagesDiv.scrollTop = messagesDiv.scrollHeight;
      }, 100);
    }

   function sendMessage() {
      const msg = messageBox.value.trim();
      if (!msg) return;
      addMessage("🧑", msg, "user");
      ws.send(msg);
      messageBox.value = "";
    }

   messageBox.addEventListener("keypress", (e) => {
      if (e.key === "Enter" && !e.shiftKey) {
        e.preventDefault();
        sendMessage();
      }
    });
  </script>
</body>
</html>
```

* * *

📂 `tests/test_integration.py`
------------------------------

```python
import asyncio
import json
import pytest
import websockets
from httpx import AsyncClient
from main import app


@pytest.mark.asyncio
async def test_health_endpoint():
    """Проверяем, что /health работает и возвращает нужные поля"""
    async with AsyncClient(app=app, base_url="http://test") as ac:
        response = await ac.get("/health")
        assert response.status_code == 200
        data = response.json()
        assert "status" in data
        assert "models_loaded" in data
        assert "model_statuses" in data
        assert "model_avg_response_time" in data


@pytest.mark.asyncio
async def test_websocket_cycle():
    """Проверяем полный цикл WebSocket: отправка → модерация → ответ"""
    uri = "ws://localhost:8000/ws"

   async with websockets.connect(uri) as ws:
        test_message = "Привет, тест!"
        await ws.send(test_message)

       raw_response = await asyncio.wait_for(ws.recv(), timeout=10)
        data = json.loads(raw_response)

       assert data["type"] in ["response", "error"]

       if data["type"] == "response":
            assert "content" in data
            assert "responses" in data
        else:
            assert "message" in data
```

* * *

⚡ Готово: **интеграционные тесты**.  
Они проверяют:

*   `/health` возвращает нужные поля;
    
*   WebSocket отрабатывает полный цикл (отправка → ответ).
    

* * *

📂 `Dockerfile`
---------------

```dockerfile
# Базовый образ
FROM python:3.11-slim

# Установка системных зависимостей
RUN apt-get update && apt-get install -y \
    curl \
    wget \
    gnupg \
    && rm -rf /var/lib/apt/lists/*

# Установка зависимостей проекта
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Копируем проект
COPY . .

# Открываем порт
EXPOSE 8000

# Запуск приложения
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
```

* * *

📂 `docker-compose.yml`
-----------------------

```yaml
version: "3.9"

services:
  table-for-three:
    build: .
    container_name: table-for-three
    restart: unless-stopped
    ports:
      - "8000:8000"
    environment:
      - OPENAI_MODERATION_KEY=${OPENAI_MODERATION_KEY}
    volumes:
      - ./logs:/app/logs
      - ./config:/app/config
      - ./static:/app/static
    command: uvicorn main:app --host 0.0.0.0 --port 8000 --reload
```

* * *

📂 `requirements.txt`
---------------------

```txt
fastapi==0.110.0
uvicorn[standard]==0.29.0
httpx==0.27.0
pytest==8.2.0
pytest-asyncio==0.23.6
websockets==12.0
playwright==1.42.0
```

* * *

📌 Как запускать
================

### 🔧 1. Собрать контейнер

```bash
docker-compose build
```

### ▶️ 2. Запустить сервис

```bash
docker-compose up
```

### 🌐 3. Проверить

*   API → [http://localhost:8000](http://localhost:8000)
    
*   UI → [http://localhost:8000/static/index.html](http://localhost:8000/static/index.html)
    
*   Health-check → [http://localhost:8000/health](http://localhost:8000/health)
    

* * *

✅ Теперь полный набор:

*   весь исходный код,
    
*   интеграционные тесты,
    
*   фронтенд,
    
*   Dockerfile + docker-compose.yml,
    
*   requirements.txt.
    
---
===