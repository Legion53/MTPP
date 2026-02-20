package com.edu.kpi.ua.lab1.cpuBound;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

public class FactorizationNumber {
    public static long sequential(long startNumber, int countToFactorize) {
        long totalFactorsFound = 0;
        for (long n = startNumber; n < startNumber + countToFactorize; n++) {
            for (long i = 2; i <= Math.sqrt(n); i++) {
                if (n % i == 0) totalFactorsFound++;
            }
        }
        return totalFactorsFound;
    }

    public static long parallel(long startNumber, int countToFactorize, int threads) throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        List<Future<Long>> futures = new ArrayList<>();
        int chunk = countToFactorize / threads;

        for (int t = 0; t < threads; t++) {
            int finalT = t;
            futures.add(executor.submit(() -> {
                long count = 0;
                long start = startNumber + (finalT * chunk);
                long e = (finalT == threads - 1) ? startNumber + countToFactorize : start + chunk;

                for (long n = start; n < e; n++) {
                    for (long i = 2; i <= Math.sqrt(n); i++) {
                        if (n % i == 0) count++;
                    }
                }
                return count;
            }));
        }

        long result = 0;
        for (Future<Long> f : futures) result += f.get();
        executor.shutdown();
        return result;
    }
}