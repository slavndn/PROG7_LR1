"""
Часть 2: Потоки в Python
2.1: Программа с потоками, выводящая их имена
2.2: Многопоточная загрузка файлов
2.3: Одновременные HTTP-запросы
2.4: Вычисление факториала с потоками
2.5: Многопоточная быстрая сортировка
"""

import threading
import requests
import urllib.request
import time
from typing import List, Callable


# 2.1: Программа с потоками, выводящая их имена
def task_2_1():
    """Создает несколько потоков и выводит их имена"""
    def print_thread_name():
        thread_name = threading.current_thread().name
        print(f"Поток: {thread_name}")
        time.sleep(0.1)  # Небольшая задержка для демонстрации
    
    threads = []
    for i in range(5):
        thread = threading.Thread(target=print_thread_name, name=f"Thread-{i+1}")
        threads.append(thread)
        thread.start()
    
    for thread in threads:
        thread.join()
    
    print("Все потоки завершены\n")


# 2.2: Многопоточная загрузка файлов
def download_file(url: str, filename: str):
    """Загружает файл по URL"""
    try:
        print(f"Начинаю загрузку {filename} из {url}")
        urllib.request.urlretrieve(url, filename)
        print(f"Загружено: {filename}")
    except Exception as e:
        print(f"Ошибка при загрузке {filename}: {e}")


def task_2_2():
    """Многопоточная загрузка нескольких файлов"""
    # Примеры URL для загрузки (можно заменить на реальные)
    files_to_download = [
        ("https://httpbin.org/image/png", "image1.png"),
        ("https://httpbin.org/image/jpeg", "image2.jpg"),
        ("https://httpbin.org/image/svg", "image3.svg"),
    ]
    
    threads = []
    for url, filename in files_to_download:
        thread = threading.Thread(target=download_file, args=(url, filename))
        threads.append(thread)
        thread.start()
    
    for thread in threads:
        thread.join()
    
    print("Все файлы загружены\n")


# 2.3: Одновременные HTTP-запросы
def make_http_request(url: str):
    """Выполняет HTTP-запрос"""
    try:
        print(f"Отправляю запрос к {url}")
        response = requests.get(url, timeout=5)
        print(f"Ответ от {url}: статус {response.status_code}")
        return response
    except Exception as e:
        print(f"Ошибка при запросе к {url}: {e}")
        return None


def task_2_3():
    """Одновременные HTTP-запросы с использованием потоков"""
    urls = [
        "https://httpbin.org/get",
        "https://httpbin.org/status/200",
        "https://httpbin.org/delay/1",
        "https://httpbin.org/json",
    ]
    
    threads = []
    for url in urls:
        thread = threading.Thread(target=make_http_request, args=(url,))
        threads.append(thread)
        thread.start()
    
    for thread in threads:
        thread.join()
    
    print("Все запросы выполнены\n")


# 2.4: Вычисление факториала с потоками
def factorial_partial(start: int, end: int) -> int:
    """Вычисляет произведение чисел от start до end"""
    result = 1
    for i in range(start, end + 1):
        result *= i
    return result


def factorial_threaded(n: int, n_threads: int = 4) -> int:
    """Вычисляет факториал числа n с использованием нескольких потоков"""
    if n <= 1:
        return 1
    
    results = {}
    lock = threading.Lock()
    threads = []
    
    # Разделяем диапазон на части
    chunk_size = n // n_threads
    
    def compute_chunk(start: int, end: int, thread_id: int):
        result = factorial_partial(start, end)
        with lock:
            results[thread_id] = result
    
    for i in range(n_threads):
        start = i * chunk_size + 1
        end = (i + 1) * chunk_size if i < n_threads - 1 else n
        
        thread = threading.Thread(target=compute_chunk, args=(start, end, i))
        threads.append(thread)
        thread.start()
    
    for thread in threads:
        thread.join()
    
    # Перемножаем результаты
    result = 1
    for i in range(n_threads):
        result *= results[i]
    
    return result


def task_2_4():
    """Вычисление факториала с использованием потоков"""
    n = 20
    print(f"Вычисление факториала {n} с использованием потоков:")
    
    start_time = time.time()
    result = factorial_threaded(n, n_threads=4)
    elapsed = time.time() - start_time
    
    print(f"Результат: {result}")
    print(f"Время выполнения: {elapsed:.4f} секунд\n")


# 2.5: Многопоточная быстрая сортировка
def quicksort_sequential(arr: List[int]) -> List[int]:
    """Последовательная быстрая сортировка"""
    if len(arr) <= 1:
        return arr
    
    pivot = arr[len(arr) // 2]
    left = [x for x in arr if x < pivot]
    middle = [x for x in arr if x == pivot]
    right = [x for x in arr if x > pivot]
    
    return quicksort_sequential(left) + middle + quicksort_sequential(right)


def quicksort_threaded(arr: List[int], max_threads: int = 4) -> List[int]:
    """Многопоточная быстрая сортировка"""
    if len(arr) <= 1:
        return arr
    
    if max_threads <= 1 or len(arr) < 100:
        # Для маленьких массивов используем последовательную сортировку
        return quicksort_sequential(arr)
    
    pivot = arr[len(arr) // 2]
    left = [x for x in arr if x < pivot]
    middle = [x for x in arr if x == pivot]
    right = [x for x in arr if x > pivot]
    
    # Сортируем левую и правую части параллельно
    left_result = []
    right_result = []
    
    def sort_left():
        nonlocal left_result
        left_result = quicksort_threaded(left, max_threads // 2)
    
    def sort_right():
        nonlocal right_result
        right_result = quicksort_threaded(right, max_threads // 2)
    
    thread_left = threading.Thread(target=sort_left)
    thread_right = threading.Thread(target=sort_right)
    
    thread_left.start()
    thread_right.start()
    
    thread_left.join()
    thread_right.join()
    
    return left_result + middle + right_result


def task_2_5():
    """Многопоточная быстрая сортировка"""
    import random
    
    # Создаем случайный массив
    arr = [random.randint(1, 1000) for _ in range(1000)]
    arr_copy = arr.copy()
    
    print("Многопоточная быстрая сортировка:")
    print(f"Исходный массив (первые 20 элементов): {arr[:20]}")
    
    start_time = time.time()
    sorted_arr = quicksort_threaded(arr, max_threads=4)
    elapsed = time.time() - start_time
    
    print(f"Отсортированный массив (первые 20 элементов): {sorted_arr[:20]}")
    print(f"Время выполнения: {elapsed:.4f} секунд")
    print(f"Проверка сортировки: {sorted_arr == sorted(arr_copy)}\n")


if __name__ == "__main__":
    print("=" * 60)
    print("Часть 2: Потоки в Python")
    print("=" * 60)
    
    print("\n2.1: Программа с потоками, выводящая их имена")
    task_2_1()
    
    print("\n2.2: Многопоточная загрузка файлов")
    # task_2_2()  # Раскомментируйте для реальной загрузки
    
    print("\n2.3: Одновременные HTTP-запросы")
    task_2_3()
    
    print("\n2.4: Вычисление факториала с потоками")
    task_2_4()
    
    print("\n2.5: Многопоточная быстрая сортировка")
    task_2_5()

