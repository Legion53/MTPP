package com.edu.kpi.ua.lab2.html;

import java.util.*;
import java.util.concurrent.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

public class HtmlTagCounter {
    private final List<String> documents;
    private final List<String> targetTags = Arrays.asList("div", "a", "p", "h1", "span");
    private static final Pattern TAG_PATTERN = Pattern.compile("<([a-zA-Z1-6]+)[^>]*>");

    public HtmlTagCounter(int docCount, int tagsPerDoc) {
        documents = new ArrayList<>(docCount);
        Random rand = new Random();
        for (int i = 0; i < docCount; i++) {
            StringBuilder doc = new StringBuilder();
            doc.append("<html><body class=\"main\"> ");
            for (int j = 0; j < tagsPerDoc; j++) {
                String tag = targetTags.get(rand.nextInt(targetTags.size()));
                doc.append("<").append(tag).append(" id=\"").append(j).append("\"> text </").append(tag).append("> ");
            }
            doc.append("</body></html>");
            documents.add(doc.toString());
        }
    }

    private Map<String, Long> parseDocument(String doc) {
        Map<String, Long> localCounts = new HashMap<>();
        Matcher matcher = TAG_PATTERN.matcher(doc);
        while (matcher.find()) {
            String tag = matcher.group(1);
            if (targetTags.contains(tag)) {
                localCounts.merge(tag, 1L, Long::sum);
            }
        }
        return localCounts;
    }

    public void runSequential() {
        Map<String, Long> counts = new HashMap<>();
        for (String doc : documents) {
            parseDocument(doc).forEach((k, v) -> counts.merge(k, v, Long::sum));
        }
    }

    public void runMapReduce(int threads) throws Exception {
        ForkJoinPool customPool = new ForkJoinPool(threads);
        Map<String, Long> counts = customPool.submit(() ->
                documents.parallelStream()
                        .map(this::parseDocument)
                        .flatMap(map -> map.entrySet().stream())
                        .collect(Collectors.groupingByConcurrent(Map.Entry::getKey, Collectors.summingLong(Map.Entry::getValue)))
        ).get();
        customPool.shutdown();
    }

    public void runWorkerPool(int threads) throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        List<Callable<Map<String, Long>>> tasks = new ArrayList<>();
        int chunkSize = Math.max(1, (int) Math.ceil((double) documents.size() / threads));

        for (int i = 0; i < threads; i++) {
            final int startIdx = i * chunkSize;
            final int endIdx = Math.min(startIdx + chunkSize, documents.size());
            if (startIdx >= documents.size()) break;

            tasks.add(() -> {
                Map<String, Long> localCounts = new HashMap<>();
                for (int j = startIdx; j < endIdx; j++) {
                    parseDocument(documents.get(j)).forEach((k, v) -> localCounts.merge(k, v, Long::sum));
                }
                return localCounts;
            });
        }

        Map<String, Long> finalCounts = new ConcurrentHashMap<>();
        for (Future<Map<String, Long>> future : executor.invokeAll(tasks)) {
            future.get().forEach((k, v) -> finalCounts.merge(k, v, Long::sum));
        }
        executor.shutdown();
    }

    public void runForkJoin(int threads, int threshold) {
        ForkJoinPool pool = new ForkJoinPool(threads);
        pool.invoke(new HtmlTask(documents, 0, documents.size(), threshold));
        pool.shutdown();
    }

    class HtmlTask extends RecursiveTask<Map<String, Long>> {
        private final List<String> docs;
        private final int start, end, threshold;

        HtmlTask(List<String> docs, int start, int end, int threshold) {
            this.docs = docs; this.start = start; this.end = end; this.threshold = threshold;
        }

        @Override
        protected Map<String, Long> compute() {
            if (end - start <= threshold) {
                Map<String, Long> localCounts = new HashMap<>();
                for (int i = start; i < end; i++) {
                    parseDocument(docs.get(i)).forEach((k, v) -> localCounts.merge(k, v, Long::sum));
                }
                return localCounts;
            } else {
                int mid = start + (end - start) / 2;
                HtmlTask left = new HtmlTask(docs, start, mid, threshold);
                HtmlTask right = new HtmlTask(docs, mid, end, threshold);
                left.fork();
                Map<String, Long> rightRes = right.compute();
                Map<String, Long> leftRes = left.join();
                rightRes.forEach((k, v) -> leftRes.merge(k, v, Long::sum));
                return leftRes;
            }
        }
    }
}