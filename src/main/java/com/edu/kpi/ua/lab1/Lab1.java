package com.edu.kpi.ua.lab1;

import com.edu.kpi.ua.lab1.cpuBound.FactorizationNumber;
import com.edu.kpi.ua.lab1.cpuBound.PiMonteCarlo;
import com.edu.kpi.ua.lab1.cpuBound.PrimeNumbers;
import com.edu.kpi.ua.lab1.ioBound.FileGenerator;
import com.edu.kpi.ua.lab1.ioBound.WordCount;
import com.edu.kpi.ua.lab1.memoryBound.TransposeMatrix;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.ForkJoinPool;

public class Lab1 {

    public static long measure(Runnable task) {
        long start = System.nanoTime();
        task.run();
        long end = System.nanoTime();
        return (end - start) / 1_000_000;
    }

    public static void deleteDirectory(Path path) throws IOException {
        if (Files.exists(path)) {
            Files.walk(path)
                    .sorted(java.util.Comparator.reverseOrder())
                    .map(Path::toFile)
                    .forEach(java.io.File::delete);
        }
    }

    public static void main(String[] args) throws Exception {
        List<Integer> threadOptions = List.of(1, 2, 4, 8);

        System.out.println("PI Monte-Carlo (CPU-bount)");

        long piSequentialTime = measure(() ->
                PiMonteCarlo.sequential(100_000_000)
        );

        System.out.println("Sequential Time: " + piSequentialTime + " ms\n");

        for (int t : threadOptions) {

            long parallelTime = measure(() -> {
                try {
                    PiMonteCarlo.parallel(100_000_000, t);
                } catch (Exception e) {
                    e.printStackTrace();
                }
            });

            double speedup = (double) piSequentialTime / parallelTime;
            double efficiency = speedup / t;

            System.out.printf(
                    "Threads: %d | Time: %d ms | Speedup: %.2f | Efficiency: %.2f%n",
                    t, parallelTime, speedup, efficiency
            );
        }


        System.out.println("\nPrime numbers (CPU-BOUND)");

        long primeSequentialTime = measure(() ->
                PrimeNumbers.sequential(1, 5_000_000)
        );

        System.out.println("Sequential Time: " + primeSequentialTime + " ms\n");

        for (int t : threadOptions) {

            long parallelTime = measure(() -> {
                try {
                    PrimeNumbers.parallel(1, 5_000_000, t);
                } catch (Exception e) {
                    e.printStackTrace();
                }
            });

            double speedup = (double) primeSequentialTime / parallelTime;
            double efficiency = speedup / t;

            System.out.printf(
                    "Threads: %d | Time: %d ms | Speedup: %.2f | Efficiency: %.2f%n",
                    t, parallelTime, speedup, efficiency
            );
        }

        System.out.println("\n Factorization number (CPU-bound)");


        long factorSequentialTime = measure(() ->
                FactorizationNumber.sequential(10_000_000L, 100_000)
        );

        System.out.println("Sequential Time: " + factorSequentialTime + " ms\n");

        for (int t : threadOptions) {

            long parallelTime = measure(() -> {
                try {
                    FactorizationNumber.parallel(10_000_000L, 100_000, t);
                } catch (Exception e) {
                    e.printStackTrace();
                }
            });

            double speedup = (double) factorSequentialTime / parallelTime;
            double efficiency = speedup / t;

            System.out.printf(
                    "Threads: %d | Time: %d ms | Speedup: %.2f | Efficiency: %.2f%n",
                    t, parallelTime, speedup, efficiency
            );
        }

        System.out.println("\n Matrix transpose (Memory-bound) ");

        int size = 10000;
        int[][] matrix = TransposeMatrix.generateMatrix(size);

        long matrixSequentialTime = measure(() -> {
            int[][] result = new int[size][size];
            TransposeMatrix.sequential(matrix, result);
        });

        System.out.println("Sequential Time: " + matrixSequentialTime + " ms\n");

        for (int t : threadOptions) {

            int[][] result = new int[size][size];
            ForkJoinPool pool = new ForkJoinPool(t);

            long start = System.nanoTime();
            pool.invoke(new TransposeMatrix(matrix, result, 0, size));
            long end = System.nanoTime();

            long parallelTime = (end - start) / 1_000_000;

            double speedup = (double) matrixSequentialTime / parallelTime;
            double efficiency = speedup / t;

            System.out.printf(
                    "Threads: %d | Time: %d ms | Speedup: %.2f | Efficiency: %.2f%n",
                    t, parallelTime, speedup, efficiency
            );

            pool.shutdown();
        }

        System.out.println("\n Word count (IO-bound)");

        Path dir = Path.of("test_files");
        deleteDirectory(dir);
        FileGenerator.generate(dir, 1000);

        long ioSequentialTime = measure(() -> {
            try {
                WordCount.sequential(dir);
            } catch (Exception e) {
                e.printStackTrace();
            }
        });

        System.out.println("Sequential Time: " + ioSequentialTime + " ms\n");

        for (int t : threadOptions) {
            deleteDirectory(dir);
            FileGenerator.generate(dir, 1000);

            long parallelTime = measure(() -> {
                try {
                    WordCount.parallel(dir, t);
                } catch (Exception e) {
                    e.printStackTrace();
                }
            });

            double speedup = (double) ioSequentialTime / parallelTime;
            double efficiency = speedup / t;

            System.out.printf(
                    "Threads: %d | Time: %d ms | Speedup: %.2f | Efficiency: %.2f%n",
                    t, parallelTime, speedup, efficiency
            );
        }
    }
}