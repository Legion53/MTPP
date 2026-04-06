package com.edu.kpi.ua.lab2.transaction;

import java.time.LocalDate;
import java.util.*;
import java.util.concurrent.*;

public class TransactionProcessor {
    record Transaction(int userId, double amount, String currency, LocalDate date, String productType) {}

    private final List<Transaction> transactions = new ArrayList<>();

    public TransactionProcessor(int count) {
        Random rand = new Random();
        String[] currencies = {"USD", "EUR", "UAH"};
        String[] productTypes = {"Electronics", "Services", "Groceries", "Clothing"};

        for (int i = 0; i < count; i++) {
            transactions.add(new Transaction(
                    rand.nextInt(1000),
                    rand.nextDouble() * 5000,
                    currencies[rand.nextInt(3)],
                    LocalDate.now().minusDays(rand.nextInt(365)),
                    productTypes[rand.nextInt(4)]
            ));
        }
    }

    public void runSequential() {
        double total = 0;
        for (Transaction tx : transactions) {
            double rate = tx.currency().equals("USD") ? 40.0 : tx.currency().equals("EUR") ? 43.0 : 1.0;
            double amountInUah = tx.amount() * rate;
            total += (tx.userId() > 500) ? amountInUah * 0.8 : amountInUah;
        }
        System.out.printf("Загальна сума: %.2f UAH%n", total);
    }

    public void runPipeline(int threads) throws Exception {
        ExecutorService pipelineExecutor = Executors.newFixedThreadPool(threads);

        CompletableFuture<Double> pipeline = CompletableFuture.supplyAsync(() -> transactions, pipelineExecutor)
                .thenApplyAsync(txs -> txs.stream().map(tx -> {
                    double rate = tx.currency().equals("USD") ? 40.0 : tx.currency().equals("EUR") ? 43.0 : 1.0;
                    return new Transaction(tx.userId(), tx.amount() * rate, "UAH", tx.date(), tx.productType());
                }).toList(), pipelineExecutor)
                .thenApplyAsync(txs -> txs.stream().mapToDouble(tx -> tx.userId() > 500 ? tx.amount() * 0.8 : tx.amount()).sum(), pipelineExecutor);

        pipeline.get();
        pipelineExecutor.shutdown();
    }

    public void runProducerConsumer(int consumers) throws Exception {
        BlockingQueue<Transaction> queue = new LinkedBlockingQueue<>(1000);
        ExecutorService executor = Executors.newFixedThreadPool(1 + consumers);

        executor.submit(() -> {
            try {
                for (Transaction tx : transactions) {
                    queue.put(tx);
                }
                for (int i = 0; i < consumers; i++) {
                    queue.put(new Transaction(-1, 0, "", LocalDate.MIN, ""));
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });

        Callable<Double> consumer = () -> {
            double sum = 0;
            while (true) {
                Transaction tx = queue.take();
                if (tx.userId() == -1) break;

                double rate = tx.currency().equals("USD") ? 40.0 : tx.currency().equals("EUR") ? 43.0 : 1.0;
                double amount = tx.amount() * rate;
                sum += tx.userId() > 500 ? amount * 0.8 : amount;
            }
            return sum;
        };

        List<Future<Double>> futures = new ArrayList<>();
        for (int i = 0; i < consumers; i++) {
            futures.add(executor.submit(consumer));
        }

        double total = 0;
        for (Future<Double> f : futures) {
            total += f.get();
        }
        executor.shutdown();
    }
}