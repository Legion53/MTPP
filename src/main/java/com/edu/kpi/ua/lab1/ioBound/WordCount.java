package com.edu.kpi.ua.lab1.ioBound;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

public class WordCount {
    public static long sequential(Path dir) throws IOException {
        return Files.walk(dir)
                .filter(Files::isRegularFile)
                .mapToLong(path -> {
                    try {
                        return Files.lines(path)
                                .flatMap(line -> Arrays.stream(line.split("\\s+")))
                                .count();
                    } catch (IOException e) {
                        return 0;
                    }
                }).sum();
    }

    public static long parallel(Path dir, int threads) throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        List<Future<Long>> futures = new ArrayList<>();

        Files.walk(dir)
                .filter(Files::isRegularFile)
                .forEach(path -> futures.add(executor.submit(() -> {
                    return Files.lines(path)
                            .flatMap(line -> Arrays.stream(line.split("\\s+")))
                            .count();
                })));

        long total = 0;
        for (Future<Long> f : futures)
            total += f.get();

        executor.shutdown();
        return total;
    }
}
