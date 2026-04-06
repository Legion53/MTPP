package com.edu.kpi.ua.lab2.stats;

import java.util.*;
import java.util.concurrent.*;
import java.util.stream.DoubleStream;

public class ArrayStatistics {
    private final double[] dataArray;

    public ArrayStatistics(int size) {
        dataArray = new double[size];
        Random rand = new Random();
        for (int i = 0; i < size; i++) dataArray[i] = (rand.nextDouble() * 1000) - 500;
    }

    private double calculateMedian(boolean parallel) {
        double[] copy = Arrays.copyOf(dataArray, dataArray.length);
        if (parallel) {
            Arrays.parallelSort(copy);
        } else {
            Arrays.sort(copy);
        }
        int mid = copy.length / 2;
        return copy.length % 2 == 0 ? (copy[mid - 1] + copy[mid]) / 2.0 : copy[mid];
    }

    public void runSequential() {
        DoubleSummaryStatistics stats = Arrays.stream(dataArray).summaryStatistics();
        double median = calculateMedian(false);
        System.out.printf("Min: %.2f | Max: %.2f | Avg: %.2f | Med: %.2f%n",
                stats.getMin(), stats.getMax(), stats.getAverage(), median);
    }

    public void runMapReduce(int threads) throws Exception {
        ForkJoinPool customPool = new ForkJoinPool(threads);
        DoubleSummaryStatistics stats = customPool.submit(() -> DoubleStream.of(dataArray).parallel().summaryStatistics()).get();
        double median = calculateMedian(true);
        customPool.shutdown();
        System.out.printf("Min: %.2f | Max: %.2f | Avg: %.2f | Med: %.2f%n",
                stats.getMin(), stats.getMax(), stats.getAverage(), median);
    }

    public void runWorkerPool(int threads) throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        int chunkSize = Math.max(1, (int) Math.ceil((double) dataArray.length / threads));
        List<Callable<DoubleSummaryStatistics>> tasks = new ArrayList<>();

        for (int i = 0; i < threads; i++) {
            final int sIdx = i * chunkSize;
            final int eIdx = Math.min(sIdx + chunkSize, dataArray.length);
            if (sIdx >= dataArray.length) break;

            tasks.add(() -> {
                DoubleSummaryStatistics locStats = new DoubleSummaryStatistics();
                for (int j = sIdx; j < eIdx; j++) locStats.accept(dataArray[j]);
                return locStats;
            });
        }

        DoubleSummaryStatistics totalStats = new DoubleSummaryStatistics();
        for (Future<DoubleSummaryStatistics> f : executor.invokeAll(tasks)) totalStats.combine(f.get());
        double median = calculateMedian(true);
        executor.shutdown();
        System.out.printf("Min: %.2f | Max: %.2f | Avg: %.2f | Med: %.2f%n",
                totalStats.getMin(), totalStats.getMax(), totalStats.getAverage(), median);
    }

    public void runForkJoin(int threads, int threshold) {
        ForkJoinPool pool = new ForkJoinPool(threads);
        StatsResult stats = pool.invoke(new ArrayStatsTask(dataArray, 0, dataArray.length, threshold));
        double median = calculateMedian(true);
        double avg = stats.sum / dataArray.length;
        pool.shutdown();
        System.out.printf("Min: %.2f | Max: %.2f | Avg: %.2f | Med: %.2f%n",
                stats.min, stats.max, avg, median);
    }

    static class StatsResult {
        double min = Double.POSITIVE_INFINITY, max = Double.NEGATIVE_INFINITY, sum = 0;
    }

    class ArrayStatsTask extends RecursiveTask<StatsResult> {
        private final double[] array;
        private final int start, end, threshold;

        ArrayStatsTask(double[] array, int start, int end, int threshold) {
            this.array = array; this.start = start; this.end = end; this.threshold = threshold;
        }

        @Override
        protected StatsResult compute() {
            StatsResult res = new StatsResult();
            if (end - start <= threshold) {
                for (int i = start; i < end; i++) {
                    if (array[i] < res.min) res.min = array[i];
                    if (array[i] > res.max) res.max = array[i];
                    res.sum += array[i];
                }
                return res;
            } else {
                int mid = start + (end - start) / 2;
                ArrayStatsTask left = new ArrayStatsTask(array, start, mid, threshold);
                ArrayStatsTask right = new ArrayStatsTask(array, mid, end, threshold);
                left.fork();
                StatsResult rRes = right.compute();
                StatsResult lRes = left.join();
                res.min = Math.min(lRes.min, rRes.min);
                res.max = Math.max(lRes.max, rRes.max);
                res.sum = lRes.sum + rRes.sum;
                return res;
            }
        }
    }
}