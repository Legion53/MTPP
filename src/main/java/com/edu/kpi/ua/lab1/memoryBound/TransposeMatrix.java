package com.edu.kpi.ua.lab1.memoryBound;

import java.util.concurrent.RecursiveAction;

public class TransposeMatrix extends RecursiveAction {

    private final int[][] matrix;
    private final int[][] result;
    private final int start;
    private final int end;

    private static final int THRESHOLD = 500;

    public TransposeMatrix(int[][] matrix, int[][] result, int start, int end) {
        this.matrix = matrix;
        this.result = result;
        this.start = start;
        this.end = end;
    }

    public static void sequential(int[][] matrix, int[][] result) {
        int size = matrix.length;

        for (int i = 0; i < size; i++) {
            for (int j = 0; j < size; j++) {
                result[j][i] = matrix[i][j];
            }
        }
    }

    @Override
    protected void compute() {
        if (end - start <= THRESHOLD) {
            for (int i = start; i < end; i++) {
                for (int j = 0; j < matrix.length; j++) {
                    result[j][i] = matrix[i][j];
                }
            }
        } else {
            int mid = (start + end) / 2;

            invokeAll(
                    new TransposeMatrix(matrix, result, start, mid),
                    new TransposeMatrix(matrix, result, mid, end)
            );
        }
    }

    public static int[][] generateMatrix(int size) {
        int[][] matrix = new int[size][size];

        for (int i = 0; i < size; i++) {
            for (int j = 0; j < size; j++) {
                matrix[i][j] = i + j;
            }
        }

        return matrix;
    }
}
