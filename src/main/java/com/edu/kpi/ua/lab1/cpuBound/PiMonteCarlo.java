package com.edu.kpi.ua.lab1.cpuBound;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

public class PiMonteCarlo {
    public static double sequential(long iterations) {
        Random random = new Random();
        long inside = 0;

        for (long i = 0; i < iterations; i++) {
            double x = random.nextDouble();
            double y = random.nextDouble();
            if (x * x + y * y <= 1)
                inside++;
        }
        return 4.0 * inside / iterations;
    }

    public static double parallel(long iterations, int threads) throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        List<Future<Long>> futures = new ArrayList<>();

        long chunk = iterations / threads;

        for (int i = 0; i < threads; i++) {
            futures.add(executor.submit(() -> {
                Random random = new Random();
                long inside = 0;
                for (long j = 0; j < chunk; j++) {
                    double x = random.nextDouble();
                    double y = random.nextDouble();
                    if (x * x + y * y <= 1)
                        inside++;
                }
                return inside;
            }));
        }

        long total = 0;
        for (Future<Long> f : futures)
            total += f.get();

        executor.shutdown();
        return 4.0 * total / iterations;
    }
}
