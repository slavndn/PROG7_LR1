"""
Часть 3: Concurrency и Futures
3.1: Интегрирование с потоками и процессами
3.2: Симуляция банка с Lock
3.3: Загрузка изображений с Future и семафором
3.4: Запись/чтение файла с Future
3.5: Программа с 3 потоками и Event
3.6: Класс Queue с RLock
3.7: Сервер и клиент с Barrier
3.8: Параллельный поиск файла
"""

import threading
import multiprocessing
import concurrent.futures
import math
import time
import timeit
import os
import importlib.util
import requests
from typing import Callable, List, Optional
from pathlib import Path


# 3.1: Интегрирование с потоками и процессами
# Функция должна быть на верхнем уровне для pickling в multiprocessing
def _integrate_process_worker(args):
    """Вспомогательная функция для работы в процессе"""
    func_name, a, b, start_idx, end_idx, n_iter = args
    
    # Импортируем функцию по имени
    import math
    func = getattr(math, func_name)
    
    h = (b - a) / n_iter
    result = 0.0
    
    for i in range(start_idx, end_idx):
        x = a + i * h
        result += func(x) * h
    
    return result


def integrate_with_processes(f: Callable, a: float, b: float, *, n_iter: int = 1000, n_processes: int = 4) -> float:
    """Интегрирование с использованием процессов"""
    # Получаем имя функции для передачи в процесс
    func_name = f.__name__
    iter_per_process = n_iter // n_processes
    
    with multiprocessing.Pool(n_processes) as pool:
        args = [
            (func_name, a, b, i * iter_per_process, 
             (i + 1) * iter_per_process if i < n_processes - 1 else n_iter, 
             n_iter)
            for i in range(n_processes)
        ]
        results = pool.map(_integrate_process_worker, args)
    
    return sum(results)


def task_3_1():
    """Дополнить решение интегрирования с потоками и процессами"""
    import sys
    import importlib.util
    
    # Динамический импорт для избежания циклических зависимостей
    spec = importlib.util.spec_from_file_location("part1_integration", "part1_integration.py")
    part1 = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(part1)
    
    integrate = part1.integrate
    integrate_threaded = part1.integrate_threaded
    
    n_iter = 10**6
    func = math.atan
    a, b = 0, math.pi / 2
    
    print("3.1: Интегрирование с потоками и процессами")
    print(f"Функция: atan, интервал: [{a}, {b}], n_iter: {n_iter}")
    print("-" * 60)
    
    # Последовательное
    time_seq = timeit.timeit(
        lambda: integrate(func, a, b, n_iter=n_iter),
        number=1
    ) * 1000
    
    # С потоками
    time_threaded = timeit.timeit(
        lambda: integrate_threaded(func, a, b, n_iter=n_iter, n_threads=4),
        number=1
    ) * 1000
    
    # С процессами
    time_processes = timeit.timeit(
        lambda: integrate_with_processes(func, a, b, n_iter=n_iter, n_processes=4),
        number=1
    ) * 1000
    
    print(f"Последовательно: {time_seq:.2f} мс")
    print(f"С потоками (4): {time_threaded:.2f} мс")
    print(f"С процессами (4): {time_processes:.2f} мс")
    print()


# 3.2: Симуляция банка с Lock
class Bank:
    """Банк с синхронизированным доступом к счетам"""
    
    def __init__(self, initial_balance: float = 0.0):
        self.balance = initial_balance
        self.lock = threading.Lock()
    
    def deposit(self, amount: float):
        """Пополнение счета"""
        with self.lock:
            old_balance = self.balance
            self.balance += amount
            print(f"Пополнение: +{amount:.2f}. Баланс: {old_balance:.2f} -> {self.balance:.2f}")
    
    def withdraw(self, amount: float):
        """Снятие со счета"""
        with self.lock:
            if self.balance >= amount:
                old_balance = self.balance
                self.balance -= amount
                print(f"Снятие: -{amount:.2f}. Баланс: {old_balance:.2f} -> {self.balance:.2f}")
                return True
            else:
                print(f"Недостаточно средств для снятия {amount:.2f}. Баланс: {self.balance:.2f}")
                return False
    
    def get_balance(self) -> float:
        """Получить текущий баланс"""
        with self.lock:
            return self.balance


def task_3_2():
    """Симуляция банка с Lock"""
    print("3.2: Симуляция банка с Lock")
    
    bank = Bank(initial_balance=1000.0)
    
    def client_operations(client_id: int):
        for _ in range(5):
            bank.deposit(100.0)
            time.sleep(0.01)
            bank.withdraw(50.0)
            time.sleep(0.01)
    
    threads = []
    for i in range(3):
        thread = threading.Thread(target=client_operations, args=(i,))
        threads.append(thread)
        thread.start()
    
    for thread in threads:
        thread.join()
    
    print(f"Финальный баланс: {bank.get_balance():.2f}\n")


# 3.3: Загрузка изображений с Future и семафором
def download_image(url: str, filename: str, semaphore: threading.Semaphore):
    """Загружает изображение с ограничением через семафор"""
    with semaphore:
        try:
            print(f"Начинаю загрузку {filename}")
            response = requests.get(url, timeout=10)
            if response.status_code == 200:
                with open(filename, 'wb') as f:
                    f.write(response.content)
                print(f"Загружено: {filename}")
                return True
        except Exception as e:
            print(f"Ошибка при загрузке {filename}: {e}")
        return False


def task_3_3():
    """Загрузка изображений с Future и семафором"""
    print("3.3: Загрузка изображений с Future и семафором")
    
    # Примеры URL (можно заменить на реальные)
    image_urls = [
        ("https://httpbin.org/image/png", "img1.png"),
        ("https://httpbin.org/image/jpeg", "img2.jpg"),
        ("https://httpbin.org/image/svg", "img3.svg"),
        ("https://httpbin.org/image/png", "img4.png"),
        ("https://httpbin.org/image/jpeg", "img5.jpg"),
    ]
    
    # Семафор ограничивает количество одновременных загрузок
    semaphore = threading.Semaphore(2)  # Максимум 2 одновременные загрузки
    
    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as executor:
        futures = [
            executor.submit(download_image, url, filename, semaphore)
            for url, filename in image_urls
        ]
        
        results = [future.result() for future in concurrent.futures.as_completed(futures)]
    
    print(f"Загружено успешно: {sum(results)} из {len(image_urls)}\n")


# 3.4: Запись/чтение файла с Future
def write_to_file(filename: str, data: List[str], future: concurrent.futures.Future):
    """Записывает данные в файл"""
    print("Поток записи: начинаю запись...")
    time.sleep(0.5)  # Симуляция записи
    
    with open(filename, 'w') as f:
        for line in data:
            f.write(line + '\n')
    
    print("Поток записи: запись завершена")
    future.set_result(True)


def read_from_file(filename: str, future: concurrent.futures.Future):
    """Читает данные из файла после завершения записи"""
    # Ждем завершения записи
    future.result()
    
    print("Поток чтения: начинаю чтение...")
    time.sleep(0.2)
    
    with open(filename, 'r') as f:
        content = f.read()
    
    print(f"Поток чтения: прочитано {len(content)} символов")
    return content


def task_3_4():
    """Запись/чтение файла с Future"""
    print("3.4: Запись/чтение файла с Future")
    
    filename = "test_file.txt"
    data = [f"Строка {i}" for i in range(10)]
    
    future = concurrent.futures.Future()
    
    writer_thread = threading.Thread(target=write_to_file, args=(filename, data, future))
    reader_thread = threading.Thread(target=read_from_file, args=(filename, future))
    
    writer_thread.start()
    reader_thread.start()
    
    writer_thread.join()
    reader_thread.join()
    
    # Удаляем тестовый файл
    if os.path.exists(filename):
        os.remove(filename)
    
    print("Операции завершены\n")


# 3.5: Программа с 3 потоками и Event
def task_3_5():
    """Программа с 3 потоками и Event"""
    print("3.5: Программа с 3 потоками и Event")
    
    event = threading.Event()
    
    def set_event_periodically():
        """Устанавливает событие каждую секунду"""
        for i in range(5):
            time.sleep(1)
            print(f"Поток 1: Устанавливаю событие (итерация {i+1})")
            event.set()
            time.sleep(0.1)
            event.clear()
    
    def wait_for_event():
        """Ждет наступления события"""
        while True:
            event.wait()
            print("Поток 2: Event occurred!")
            time.sleep(0.1)
            if not event.is_set():
                break
    
    def check_event_periodically():
        """Проверяет событие каждую секунду"""
        count = 0
        while not event.is_set() and count < 10:
            print("Поток 3: Event did not occur")
            time.sleep(1)
            count += 1
        if event.is_set():
            print("Поток 3: Событие произошло, останавливаюсь")
    
    thread1 = threading.Thread(target=set_event_periodically)
    thread2 = threading.Thread(target=wait_for_event)
    thread3 = threading.Thread(target=check_event_periodically)
    
    thread1.start()
    thread2.start()
    thread3.start()
    
    thread1.join()
    thread2.join()
    thread3.join()
    
    print("Все потоки завершены\n")


# 3.6: Класс Queue с RLock
class ThreadSafeQueue:
    """Потокобезопасная очередь с использованием RLock"""
    
    def __init__(self):
        self._items = []
        self._lock = threading.RLock()
    
    def enqueue(self, item):
        """Добавляет элемент в очередь"""
        with self._lock:
            self._items.append(item)
            print(f"Добавлен элемент: {item}. Размер очереди: {len(self._items)}")
    
    def dequeue(self):
        """Удаляет и возвращает элемент из очереди"""
        with self._lock:
            if self._items:
                item = self._items.pop(0)
                print(f"Удален элемент: {item}. Размер очереди: {len(self._items)}")
                return item
            else:
                print("Очередь пуста")
                return None
    
    def size(self) -> int:
        """Возвращает размер очереди"""
        with self._lock:
            return len(self._items)
    
    def is_empty(self) -> bool:
        """Проверяет, пуста ли очередь"""
        with self._lock:
            return len(self._items) == 0


def task_3_6():
    """Класс Queue с RLock"""
    print("3.6: Класс Queue с RLock")
    
    queue = ThreadSafeQueue()
    
    def producer(thread_id: int):
        """Производитель элементов"""
        for i in range(5):
            queue.enqueue(f"Элемент {thread_id}-{i}")
            time.sleep(0.1)
    
    def consumer(thread_id: int):
        """Потребитель элементов"""
        for _ in range(5):
            item = queue.dequeue()
            if item:
                time.sleep(0.1)
    
    threads = []
    for i in range(2):
        thread = threading.Thread(target=producer, args=(i,))
        threads.append(thread)
        thread.start()
    
    for i in range(2):
        thread = threading.Thread(target=consumer, args=(i,))
        threads.append(thread)
        thread.start()
    
    for thread in threads:
        thread.join()
    
    print(f"Финальный размер очереди: {queue.size()}\n")


# 3.7: Сервер и клиент с Barrier
def task_3_7():
    """Сервер и клиент с Barrier"""
    print("3.7: Сервер и клиент с Barrier")
    
    barrier = threading.Barrier(2)  # Ждем 2 потока
    
    def server():
        print("Сервер: Инициализация...")
        time.sleep(1)
        print("Сервер: Готов к приему запросов")
        barrier.wait()  # Ждем готовности клиента
        
        print("Сервер: Получен запрос от клиента")
        time.sleep(0.5)
        print("Сервер: Отправляю ответ")
    
    def client():
        print("Клиент: Подготовка...")
        time.sleep(0.5)
        print("Клиент: Готов к отправке запроса")
        barrier.wait()  # Ждем готовности сервера
        
        print("Клиент: Отправляю запрос")
        time.sleep(0.5)
        print("Клиент: Получен ответ от сервера")
    
    server_thread = threading.Thread(target=server)
    client_thread = threading.Thread(target=client)
    
    server_thread.start()
    client_thread.start()
    
    server_thread.join()
    client_thread.join()
    
    print("Взаимодействие завершено\n")


# 3.8: Параллельный поиск файла
found_file = None
found_lock = threading.Lock()
search_stop = threading.Event()


def search_file_in_directory(directory: str, pattern: str, thread_id: int):
    """Ищет файл по шаблону в директории"""
    global found_file
    
    if search_stop.is_set():
        return
    
    try:
        path = Path(directory)
        if not path.exists():
            return
        
        # Ищем файлы, соответствующие шаблону
        for file_path in path.rglob(pattern):
            if search_stop.is_set():
                return
            
            with found_lock:
                if found_file is None:
                    found_file = str(file_path)
                    search_stop.set()
                    print(f"Поток {thread_id}: Найден файл: {found_file}")
                    return
    except Exception as e:
        print(f"Поток {thread_id}: Ошибка при поиске: {e}")


def task_3_8():
    """Параллельный поиск файла"""
    print("3.8: Параллельный поиск файла")
    
    # Создаем тестовую структуру директорий
    test_dirs = ["test_dir1", "test_dir2", "test_dir3"]
    for dir_name in test_dirs:
        os.makedirs(dir_name, exist_ok=True)
        # Создаем тестовый файл в одной из директорий
        if dir_name == "test_dir2":
            with open(f"{dir_name}/target_file.txt", "w") as f:
                f.write("test")
    
    # Сбрасываем глобальные переменные
    global found_file
    found_file = None
    search_stop.clear()
    
    pattern = "target_file.txt"
    threads = []
    
    for i, directory in enumerate(test_dirs):
        thread = threading.Thread(target=search_file_in_directory, args=(directory, pattern, i))
        threads.append(thread)
        thread.start()
    
    for thread in threads:
        thread.join()
    
    if found_file:
        print(f"Файл найден: {found_file}")
    else:
        print("Файл не найден")
    
    # Очистка
    import shutil
    for dir_name in test_dirs:
        if os.path.exists(dir_name):
            shutil.rmtree(dir_name)
    
    print()


if __name__ == "__main__":
    # Защита для multiprocessing на Windows и macOS
    multiprocessing.freeze_support()
    
    print("=" * 60)
    print("Часть 3: Concurrency и Futures")
    print("=" * 60)
    
    task_3_1()
    task_3_2()
    # task_3_3()  # Раскомментируйте для реальной загрузки
    task_3_4()
    task_3_5()
    task_3_6()
    task_3_7()
    task_3_8()

