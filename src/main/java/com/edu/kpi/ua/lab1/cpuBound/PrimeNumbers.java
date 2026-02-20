package com.edu.kpi.ua.lab1.cpuBound;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

public class PrimeNumbers {
    private static boolean isPrime(long n) {
        if (n < 2) return false;
        for (long i = 2; i * i <= n; i++)
            if (n % i == 0) return false;
        return true;
    }

    public static long sequential(long start, long end) {
        long count = 0;
        for (long i = start; i <= end; i++) {
            if (isPrime(i)) count++;
        }
        return count;
    }

    public static long parallel(long start, long end, int threads) throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        List<Future<Long>> futures = new ArrayList<>();
        long range = (end - start) / threads;

        for (int t = 0; t < threads; t++) {
            long s = start + t * range;
            long e = (t == threads - 1) ? end : s + range;

            futures.add(executor.submit(() -> {
                long count = 0;
                for (long i = s; i <= e; i++) {
                    if (isPrime(i)) count++;
                }
                return count;
            }));
        }

        long totalCount = 0;
        for (Future<Long> f : futures) totalCount += f.get();
        executor.shutdown();
        return totalCount;
    }
}