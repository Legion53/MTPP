package com.edu.kpi.ua.lab2.matrix;

import java.util.Random;
import java.util.concurrent.*;
import java.util.stream.IntStream;

public class MatrixMultiplier {
    private final int size;
    private final double[][] A, B, BT, C;

    public MatrixMultiplier(int size) {
        this.size = size;
        A = new double[size][size];
        B = new double[size][size];
        BT = new double[size][size];
        C = new double[size][size];

        Random rand = new Random();
        for (int i = 0; i < size; i++) {
            for (int j = 0; j < size; j++) {
                A[i][j] = rand.nextDouble();
                B[i][j] = rand.nextDouble();
            }
        }
        for (int i = 0; i < size; i++) {
            for (int j = 0; j < size; j++) {
                BT[j][i] = B[i][j];
            }
        }
    }

    public void runSequential() {
        for (int i = 0; i < size; i++) {
            for (int j = 0; j < size; j++) {
                double sum = 0;
                for (int k = 0; k < size; k++) {
                    sum += A[i][k] * BT[j][k];
                }
                C[i][j] = sum;
            }
        }
    }

    public void runMapReduce(int threads) throws Exception {
        ForkJoinPool customPool = new ForkJoinPool(threads);
        customPool.submit(() -> {
            IntStream.range(0, size).parallel().forEach(i -> {
                for (int j = 0; j < size; j++) {
                    double sum = 0;
                    for (int k = 0; k < size; k++) sum += A[i][k] * BT[j][k];
                    C[i][j] = sum;
                }
            });
        }).get();
        customPool.shutdown();
    }

    public void runWorkerPool(int threads) throws InterruptedException {
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        int chunkSize = Math.max(1, (int) Math.ceil((double) size / threads));

        for (int i = 0; i < threads; i++) {
            final int startRow = i * chunkSize;
            final int endRow = Math.min(startRow + chunkSize, size);
            if (startRow >= size) break;

            executor.submit(() -> {
                for (int r = startRow; r < endRow; r++) {
                    for (int c = 0; c < size; c++) {
                        double sum = 0;
                        for (int k = 0; k < size; k++) {
                            sum += A[r][k] * BT[c][k];
                        }
                        C[r][c] = sum;
                    }
                }
            });
        }
        executor.shutdown();
        executor.awaitTermination(5, TimeUnit.MINUTES);
    }

    public void runForkJoin(int threads, int threshold) {
        ForkJoinPool pool = new ForkJoinPool(threads);
        pool.invoke(new MatrixTask(0, size, threshold));
        pool.shutdown();
    }

    class MatrixTask extends RecursiveAction {
        private final int startRow, endRow, threshold;

        MatrixTask(int startRow, int endRow, int threshold) {
            this.startRow = startRow; this.endRow = endRow; this.threshold = threshold;
        }

        @Override
        protected void compute() {
            if (endRow - startRow <= threshold) {
                for (int i = startRow; i < endRow; i++) {
                    for (int j = 0; j < size; j++) {
                        double sum = 0;
                        for (int k = 0; k < size; k++) sum += A[i][k] * BT[j][k];
                        C[i][j] = sum;
                    }
                }
            } else {
                int mid = startRow + (endRow - startRow) / 2;
                invokeAll(new MatrixTask(startRow, mid, threshold), new MatrixTask(mid, endRow, threshold));
            }
        }
    }
}