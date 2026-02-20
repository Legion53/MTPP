package com.edu.kpi.ua.lab1.ioBound;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Random;

public class FileGenerator {
    public static void generate(Path dir, int fileCount) throws IOException {
        Files.createDirectories(dir);
        Random random = new Random();

        for (int i = 0; i < fileCount; i++) {
            Path file = dir.resolve("file_" + i + ".txt");

            try (BufferedWriter writer = Files.newBufferedWriter(file)) {
                for (int j = 0; j < 500; j++) {
                    writer.write("word" + random.nextInt(5000) + " " + random.nextDouble(5000) + " ");
                }
            }
        }
    }
}
