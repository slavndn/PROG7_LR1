"""
Часть 4: Асинхронность
4.1: Простая асинхронная функция с отображением времени
4.2: Улучшенная версия с цветами и Esc
4.3: asyncio.gather для параллельных задач
4.4: Запросы к веб-серверу и БД RNACentral
4.5: Асинхронный веб-скрапер
4.6: Скрапер как менеджер контекста
4.7: Сервер и клиент с asyncio и HTTPS
"""

import asyncio
import aiohttp
import asyncpg
import json
import time
import os
from datetime import datetime
from typing import List, Optional
from termcolor import colored
from pynput import keyboard
import ssl
import aiofiles


# 4.1: Простая асинхронная функция с отображением времени
async def task_4_1():
    """Асинхронная функция, отображающая текущее время каждую секунду"""
    print("4.1: Асинхронная функция с отображением времени")
    print("Нажмите Ctrl+C для выхода\n")
    
    try:
        while True:
            current_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            print(f"Текущее время: {current_time}")
            await asyncio.sleep(1)
    except KeyboardInterrupt:
        print("\nПрограмма завершена\n")


# 4.2: Улучшенная версия с цветами и Esc
stop_flag = False


def on_press(key):
    """Обработчик нажатия клавиши"""
    global stop_flag
    try:
        if key == keyboard.Key.esc:
            stop_flag = True
            return False
    except AttributeError:
        pass


async def task_4_2():
    """Улучшенная версия с цветами и обработкой Esc"""
    print("4.2: Улучшенная версия с цветами и Esc")
    print("Нажмите Esc для выхода\n")
    
    global stop_flag
    stop_flag = False
    
    # Запускаем слушатель клавиатуры в отдельном потоке
    listener = keyboard.Listener(on_press=on_press)
    listener.start()
    
    colors = ['red', 'green', 'yellow', 'blue', 'magenta', 'cyan']
    color_index = 0
    
    try:
        while not stop_flag:
            current_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            color = colors[color_index % len(colors)]
            colored_time = colored(current_time, color)
            print(f"\r{colored_time}", end='', flush=True)
            color_index += 1
            await asyncio.sleep(1)
    except Exception as e:
        print(f"\nОшибка: {e}")
    finally:
        listener.stop()
        print("\nПрограмма завершена\n")


# 4.3: asyncio.gather для параллельных задач
async def async_task_1():
    """Первая асинхронная задача"""
    print("Задача 1: Начало")
    await asyncio.sleep(2)
    result = "Результат задачи 1"
    print("Задача 1: Завершена")
    return result


async def async_task_2():
    """Вторая асинхронная задача"""
    print("Задача 2: Начало")
    await asyncio.sleep(1)
    result = "Результат задачи 2"
    print("Задача 2: Завершена")
    return result


def process_results(results):
    """Обрабатывает результаты в цикле"""
    print("\nОбработка результатов:")
    for i, result in enumerate(results, 1):
        print(f"  Результат {i}: {result}")


async def task_4_3():
    """asyncio.gather для параллельных задач"""
    print("4.3: asyncio.gather для параллельных задач")
    
    # Выполняем задачи параллельно
    results = await asyncio.gather(
        async_task_1(),
        async_task_2()
    )
    
    # Обрабатываем результаты
    process_results(results)
    print()


# 4.4: Запросы к веб-серверу и БД RNACentral
WEB_SERVER_URL = "https://rnacentral.org/api/v1/rna/"
DB_CONNECTION_STRING = \
    "postgres://reader:NWDMCE5xdipIjRrp@hh-pgsql-public.ebi.ac.uk:5432/pfmegrnargs"


async def fetch_web_data(session: aiohttp.ClientSession):
    """Запрос к веб-серверу RNACentral"""
    try:
        async with session.get(WEB_SERVER_URL, params={"page_size": 1}) as response:
            if response.status == 200:
                data = await response.json()
                return json.dumps(data, indent=2, ensure_ascii=False)
            else:
                return f"Ошибка HTTP: {response.status}"
    except Exception as e:
        return f"Ошибка при запросе к веб-серверу: {e}"


async def fetch_db_data():
    """Запрос к базе данных RNACentral"""
    try:
        conn = await asyncpg.connect(DB_CONNECTION_STRING)
        try:
            result = await conn.fetchval("SELECT COUNT(*) FROM rna LIMIT 1")
            return f"Количество записей в БД: {result}"
        finally:
            await conn.close()
    except Exception as e:
        return f"Ошибка при запросе к БД: {e}"


async def task_4_4():
    """Запросы к веб-серверу и БД RNACentral"""
    print("4.4: Запросы к веб-серверу и БД RNACentral")
    
    async with aiohttp.ClientSession() as session:
        # Выполняем запросы параллельно
        web_result, db_result = await asyncio.gather(
            fetch_web_data(session),
            fetch_db_data()
        )
        
        print("\nРезультат запроса к веб-серверу:")
        print(web_result[:500] + "..." if len(web_result) > 500 else web_result)
        print("\nРезультат запроса к БД:")
        print(db_result)
        print()


# 4.5: Асинхронный веб-скрапер
class WebScraper:
    """Асинхронный веб-скрапер"""
    
    def __init__(self, max_concurrent: int = 5):
        self.max_concurrent = max_concurrent
        self.session: Optional[aiohttp.ClientSession] = None
    
    async def scrape_url(self, url: str) -> dict:
        """Скрапит одну страницу"""
        try:
            async with self.session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as response:
                if response.status == 200:
                    text = await response.text()
                    return {
                        "url": url,
                        "status": response.status,
                        "length": len(text),
                        "title": self._extract_title(text)
                    }
                else:
                    return {"url": url, "status": response.status, "error": "HTTP error"}
        except Exception as e:
            return {"url": url, "error": str(e)}
    
    def _extract_title(self, html: str) -> str:
        """Извлекает заголовок из HTML"""
        import re
        match = re.search(r'<title>(.*?)</title>', html, re.IGNORECASE | re.DOTALL)
        return match.group(1).strip() if match else "No title"
    
    async def scrape_urls(self, urls: List[str]) -> List[dict]:
        """Скрапит список URL"""
        if not self.session:
            self.session = aiohttp.ClientSession()
        
        semaphore = asyncio.Semaphore(self.max_concurrent)
        
        async def scrape_with_semaphore(url: str):
            async with semaphore:
                return await self.scrape_url(url)
        
        tasks = [scrape_with_semaphore(url) for url in urls]
        results = await asyncio.gather(*tasks)
        return results
    
    async def close(self):
        """Закрывает сессию"""
        if self.session:
            await self.session.close()


async def task_4_5():
    """Асинхронный веб-скрапер"""
    print("4.5: Асинхронный веб-скрапер")
    
    # Загружаем URLs из файла или используем примеры
    urls = [
        "https://httpbin.org/html",
        "https://httpbin.org/json",
        "https://httpbin.org/xml",
    ]
    
    # Если есть файл с URLs, загружаем его
    urls_file = "urls.txt"
    if os.path.exists(urls_file):
        async with aiofiles.open(urls_file, 'r') as f:
            content = await f.read()
            urls = [line.strip() for line in content.split('\n') if line.strip()]
    
    scraper = WebScraper(max_concurrent=3)
    
    try:
        results = await scraper.scrape_urls(urls)
        
        print("\nРезультаты скрапинга:")
        for result in results:
            print(f"  URL: {result.get('url')}")
            print(f"    Статус: {result.get('status', 'N/A')}")
            if 'length' in result:
                print(f"    Длина: {result['length']} символов")
            if 'title' in result:
                print(f"    Заголовок: {result['title']}")
            if 'error' in result:
                print(f"    Ошибка: {result['error']}")
            print()
    finally:
        await scraper.close()
    
    print()


# 4.6: Скрапер как менеджер контекста
class AsyncWebScraperContext:
    """Асинхронный веб-скрапер как менеджер контекста"""
    
    def __init__(self, max_concurrent: int = 5):
        self.max_concurrent = max_concurrent
        self.session: Optional[aiohttp.ClientSession] = None
    
    async def __aenter__(self):
        """Вход в контекст"""
        self.session = aiohttp.ClientSession()
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Выход из контекста"""
        if self.session:
            await self.session.close()
        return False
    
    async def scrape_url(self, url: str) -> dict:
        """Скрапит одну страницу"""
        try:
            async with self.session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as response:
                if response.status == 200:
                    text = await response.text()
                    return {
                        "url": url,
                        "status": response.status,
                        "length": len(text)
                    }
                else:
                    return {"url": url, "status": response.status, "error": "HTTP error"}
        except Exception as e:
            return {"url": url, "error": str(e)}
    
    async def scrape_urls(self, urls: List[str]) -> List[dict]:
        """Скрапит список URL"""
        semaphore = asyncio.Semaphore(self.max_concurrent)
        
        async def scrape_with_semaphore(url: str):
            async with semaphore:
                return await self.scrape_url(url)
        
        tasks = [scrape_with_semaphore(url) for url in urls]
        results = await asyncio.gather(*tasks)
        return results


async def task_4_6():
    """Скрапер как менеджер контекста"""
    print("4.6: Скрапер как менеджер контекста")
    
    urls = [
        "https://httpbin.org/html",
        "https://httpbin.org/json",
    ]
    
    async with AsyncWebScraperContext(max_concurrent=2) as scraper:
        results = await scraper.scrape_urls(urls)
        
        print("\nРезультаты скрапинга:")
        for result in results:
            print(f"  URL: {result.get('url')}")
            print(f"    Статус: {result.get('status', 'N/A')}")
            if 'length' in result:
                print(f"    Длина: {result['length']} символов")
            print()
    
    print()


# 4.7: Сервер и клиент с asyncio и HTTPS
async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
    """Обработчик клиентских подключений"""
    addr = writer.get_extra_info('peername')
    print(f"Подключен клиент: {addr}")
    
    try:
        while True:
            data = await reader.read(1024)
            if not data:
                break
            
            message = data.decode()
            print(f"Получено от {addr}: {message}")
            
            # Эхо-ответ
            response = f"Эхо: {message}"
            writer.write(response.encode())
            await writer.drain()
    except Exception as e:
        print(f"Ошибка при обработке клиента {addr}: {e}")
    finally:
        print(f"Отключен клиент: {addr}")
        writer.close()
        await writer.wait_closed()


async def start_server(host: str = 'localhost', port: int = 8888):
    """Запускает асинхронный сервер"""
    # Для HTTPS нужен SSL контекст (упрощенная версия без реальных сертификатов)
    # В реальном приложении нужны сертификаты
    server = await asyncio.start_server(handle_client, host, port)
    addr = server.sockets[0].getsockname()
    print(f"Сервер запущен на {addr}")
    
    async with server:
        await server.serve_forever()


async def client_task(host: str = 'localhost', port: int = 8888):
    """Клиентская задача"""
    await asyncio.sleep(1)  # Ждем запуска сервера
    
    try:
        reader, writer = await asyncio.open_connection(host, port)
        
        messages = ["Привет", "Как дела?", "Тест"]
        for msg in messages:
            print(f"Отправляю: {msg}")
            writer.write(msg.encode())
            await writer.drain()
            
            response = await reader.read(1024)
            print(f"Получено: {response.decode()}")
            await asyncio.sleep(0.5)
        
        writer.close()
        await writer.wait_closed()
    except Exception as e:
        print(f"Ошибка клиента: {e}")


async def task_4_7():
    """Сервер и клиент с asyncio"""
    print("4.7: Сервер и клиент с asyncio")
    print("Примечание: Для HTTPS нужны сертификаты, используем обычный TCP\n")
    
    # Запускаем сервер и клиент параллельно
    await asyncio.gather(
        start_server('localhost', 8888),
        client_task('localhost', 8888),
        return_exceptions=True
    )


async def main():
    """Главная функция для запуска всех задач"""
    print("=" * 60)
    print("Часть 4: Асинхронность")
    print("=" * 60)
    print()
    
    # Раскомментируйте нужные задачи для запуска
    
    # task_4_1()  # Раскомментируйте для запуска (бесконечный цикл)
    # await task_4_2()  # Раскомментируйте для запуска (бесконечный цикл)
    await task_4_3()
    # await task_4_4()  # Требует подключения к интернету
    await task_4_5()
    await task_4_6()
    # await task_4_7()  # Раскомментируйте для запуска сервера/клиента


if __name__ == "__main__":
    asyncio.run(main())

