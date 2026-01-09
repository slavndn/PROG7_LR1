"""
Часть 1: Простое интегрирование
Реализация численного интегрирования с последовательными вычислениями
и с использованием потоков (Thread, Lock)
"""

import math
import threading
import timeit
from typing import Callable


def integrate(f: Callable, a: float, b: float, *, n_iter: int = 1000) -> float:
    """
    Написание программы для численного интегрирования площади под кривой.
    Использует метод прямоугольников (метод левых прямоугольников).
    
    Args:
        f: Функция для интегрирования
        a: Нижний предел интегрирования
        b: Верхний предел интегрирования
        n_iter: Количество итераций (подинтервалов)
    
    Returns:
        Приближенное значение интеграла
    """
    h = (b - a) / n_iter
    result = 0.0
    
    for i in range(n_iter):
        x = a + i * h
        result += f(x) * h
    
    return result


def integrate_threaded(f: Callable, a: float, b: float, *, n_iter: int = 1000, n_threads: int = 4) -> float:
    """
    Реализация численного интегрирования с использованием потоков.
    Каждый поток обрабатывает свою часть интервала.
    
    Args:
        f: Функция для интегрирования
        a: Нижний предел интегрирования
        b: Верхний предел интегрирования
        n_iter: Количество итераций (подинтервалов)
        n_threads: Количество потоков
    
    Returns:
        Приближенное значение интеграла
    """
    result = 0.0
    lock = threading.Lock()
    threads = []
    
    # Разделяем интервал на части для каждого потока
    iter_per_thread = n_iter // n_threads
    
    def integrate_part(start_idx: int, end_idx: int):
        """Интегрирование части интервала"""
        nonlocal result
        h = (b - a) / n_iter
        partial_result = 0.0
        
        for i in range(start_idx, end_idx):
            x = a + i * h
            partial_result += f(x) * h
        
        # Синхронизированное добавление к общему результату
        with lock:
            result += partial_result
    
    # Создаем и запускаем потоки
    for i in range(n_threads):
        start_idx = i * iter_per_thread
        end_idx = (i + 1) * iter_per_thread if i < n_threads - 1 else n_iter
        
        thread = threading.Thread(target=integrate_part, args=(start_idx, end_idx))
        threads.append(thread)
        thread.start()
    
    # Ждем завершения всех потоков
    for thread in threads:
        thread.join()
    
    return result


if __name__ == "__main__":
    # Тестирование функций
    print("Тестирование интегрирования sin(x) от 0 до 1:")
    result1 = integrate(math.sin, 0, 1, n_iter=1000)
    print(f"Последовательное вычисление: {result1}")
    print(f"Ожидаемое значение (1 - cos(1)): {1 - math.cos(1)}")
    print()
    
    result2 = integrate_threaded(math.sin, 0, 1, n_iter=1000, n_threads=4)
    print(f"Многопоточное вычисление (4 потока): {result2}")
    print()
    
    # Замеры времени для разных n_iter
    print("Замеры времени выполнения:")
    print("-" * 60)
    
    for n_iter in [10**4, 10**5, 10**6]:
        # Последовательное вычисление
        time_seq = timeit.timeit(
            lambda: integrate(math.sin, 0, 1, n_iter=n_iter),
            number=10
        ) / 10
        
        # Многопоточное вычисление
        time_threaded = timeit.timeit(
            lambda: integrate_threaded(math.sin, 0, 1, n_iter=n_iter, n_threads=4),
            number=10
        ) / 10
        
        print(f"n_iter = {n_iter}:")
        print(f"  Последовательно: {time_seq*1000:.2f} мс")
        print(f"  Многопоточное (4 потока): {time_threaded*1000:.2f} мс")
        print(f"  Ускорение: {time_seq/time_threaded:.2f}x")
        print()

