package com.edu.kpi.ua.lab2;

import com.edu.kpi.ua.lab2.html.HtmlTagCounter;
import com.edu.kpi.ua.lab2.matrix.MatrixMultiplier;
import com.edu.kpi.ua.lab2.stats.ArrayStatistics;
import com.edu.kpi.ua.lab2.transaction.TransactionProcessor;

import java.util.List;

public class Lab2 {
    public static long measure(Runnable task) {
        long start = System.nanoTime();
        task.run();
        long end = System.nanoTime();
        return (end - start) / 1_000_000;
    }

    public static void printMetrics(int threads, long parallelTime, long seqTime) {
        long safeParallelTime = Math.max(1, parallelTime);
        double speedup = (double) seqTime / safeParallelTime;
        double efficiency = speedup / threads;

        System.out.printf("Threads: %2d | Time: %4d ms | Speedup: %5.2f | Efficiency: %5.2f%n",
                threads, parallelTime, speedup, efficiency);
    }

    public static void main(String[] args) throws Exception {
        List<Integer> threadOptions = List.of(1, 2, 4, 8, 12);

        System.out.println("HTML Теги (Map-Reduce, WorkerPool, ForkJoin)");
        HtmlTagCounter htmlCounter = new HtmlTagCounter(10_000, 500);

        long htmlSeqTime = measure(htmlCounter::runSequential);
        System.out.println("Sequential Time: " + htmlSeqTime + " ms\n");

        System.out.println("Map-Reduce");
        for (int t : threadOptions) {
            long time = measure(() -> {
                try { htmlCounter.runMapReduce(t); }
                catch (Exception e) { e.printStackTrace(); }
            });
            printMetrics(t, time, htmlSeqTime);
        }

        System.out.println("\nWorker Pool");
        for (int t : threadOptions) {
            long time = measure(() -> {
                try { htmlCounter.runWorkerPool(t); }
                catch (Exception e) { e.printStackTrace(); }
            });
            printMetrics(t, time, htmlSeqTime);
        }

        System.out.println("\nFork-Join");
        for (int t : threadOptions) {
            long time = measure(() -> htmlCounter.runForkJoin(t, 500));
            printMetrics(t, time, htmlSeqTime);
        }

        System.out.println("\nСтатистика масиву");
        ArrayStatistics arrayStats = new ArrayStatistics(5_000_000);

        long arrSeqTime = measure(arrayStats::runSequential);
        System.out.println("Sequential Time: " + arrSeqTime + " ms\n");

        System.out.println("Map-Reduce");
        for (int t : threadOptions) {
            long time = measure(() -> {
                try { arrayStats.runMapReduce(t); }
                catch (Exception e) { e.printStackTrace(); }
            });
            printMetrics(t, time, arrSeqTime);
        }

        System.out.println("\nWorker Pool");
        for (int t : threadOptions) {
            long time = measure(() -> {
                try { arrayStats.runWorkerPool(t); }
                catch (Exception e) { e.printStackTrace(); }
            });
            printMetrics(t, time, arrSeqTime);
        }

        System.out.println("\nFork-Join");
        for (int t : threadOptions) {
            long time = measure(() -> arrayStats.runForkJoin(t, 100_000));
            printMetrics(t, time, arrSeqTime);
        }

        System.out.println("\nМноження матриць (1200 x 1200)");
        MatrixMultiplier matrixTasks = new MatrixMultiplier(1200);

        long matrixSeqTime = measure(matrixTasks::runSequential);
        System.out.println("Sequential Time: " + matrixSeqTime + " ms\n");

        System.out.println("Map-Reduce");
        for (int t : threadOptions) {
            long time = measure(() -> {
                try { matrixTasks.runMapReduce(t); }
                catch (Exception e) { e.printStackTrace(); }
            });
            printMetrics(t, time, matrixSeqTime);
        }

        System.out.println("\nWorker Pool");
        for (int t : threadOptions) {
            long time = measure(() -> {
                try { matrixTasks.runWorkerPool(t); }
                catch (Exception e) { e.printStackTrace(); }
            });
            printMetrics(t, time, matrixSeqTime);
        }

        System.out.println("\nFork-Join");
        for (int t : threadOptions) {
            long time = measure(() -> matrixTasks.runForkJoin(t, 100));
            printMetrics(t, time, matrixSeqTime);
        }

        System.out.println("\nФінансові транзакції (Pipeline, Producer-Consumer)");
        TransactionProcessor txProcessor = new TransactionProcessor(25_000_000);

        long txSeqTime = measure(txProcessor::runSequential);
        System.out.println("Sequential Time: " + txSeqTime + " ms\n");

        System.out.println("Pipeline");
        for (int t : threadOptions) {
            long time = measure(() -> {
                try { txProcessor.runPipeline(t); }
                catch (Exception e) { e.printStackTrace(); }
            });
            printMetrics(t, time, txSeqTime);
        }

        System.out.println("\nProducer-Consumer");
        for (int t : threadOptions) {
            long time = measure(() -> {
                try { txProcessor.runProducerConsumer(t); }
                catch (Exception e) { e.printStackTrace(); }
            });
            printMetrics(t, time, txSeqTime);
        }
    }
}
