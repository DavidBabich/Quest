import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Deque;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * CrptApi — потокобезопасный клиент Честного знака с блокирующим ограничением запросов.
 * Реализован единственный метод: создание документа ввода в оборот для товаров РФ.
 *
 * В реализации умышленно не используются внешние зависимости (HTTP/JSON — стандартная библиотека).
 */
public final class CrptApi {

    private final String baseUrl;
    private final RateLimiter rateLimiter;

    /**
     * @param timeUnit  интервал ограничения (секунды, минуты и т.д.)
     * @param requestLimit максимальное количество запросов на указанный интервал
     */
    public CrptApi(TimeUnit timeUnit, int requestLimit) {
        this("https://ismp.crpt.ru/api/v3", timeUnit, requestLimit);
    }

    /**
     * Расширяемый конструктор с возможностью переопределить базовый URL (напр., для тестов).
     */
    public CrptApi(String baseUrl, TimeUnit timeUnit, int requestLimit) {
        if (requestLimit <= 0) throw new IllegalArgumentException("requestLimit must be > 0");
        this.baseUrl = Objects.requireNonNull(baseUrl, "baseUrl");
        this.rateLimiter = new RateLimiter(timeUnit, requestLimit);
    }

    /**
     * Создать документ ввода в оборот (РФ).
     * Блокируется при превышении лимита, пока запрос не станет допустимым.
     *
     * @param document Java-объект документа согласно API для ввод в оборот РФ
     * @param signature Подпись в виде строки (ожидается base64, как того требует API)
     * @return HTTP-ответ тела как строка (можно адаптировать под DTO при расширении)
     */
    public String createDocument(Document document, String signature) throws IOException, InterruptedException {
        Objects.requireNonNull(document, "document");
        Objects.requireNonNull(signature, "signature");

        // Ограничение по скорости (блокирующее ожидание окна)
        rateLimiter.acquire();

        String url = baseUrl + "/lk/documents/create?signature=" + urlEncode(signature);
        String body = Json.serialize(document);
        return httpPostJson(url, body);
    }

    private static String urlEncode(String value) {
        // Простая percent-encoding через java.net.URLEncoder
        try {
            return java.net.URLEncoder.encode(value, StandardCharsets.UTF_8.name());
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private String httpPostJson(String url, String jsonBody) throws IOException {
        HttpURLConnection conn = (HttpURLConnection) new URL(url).openConnection();
        conn.setRequestMethod("POST");
        conn.setRequestProperty("Content-Type", "application/json; charset=utf-8");
        conn.setDoOutput(true);

        byte[] bytes = jsonBody.getBytes(StandardCharsets.UTF_8);
        conn.setFixedLengthStreamingMode(bytes.length);
        try (OutputStream os = conn.getOutputStream()) {
            os.write(bytes);
        }

        int code = conn.getResponseCode();
        InputStream is = code >= 200 && code < 300 ? conn.getInputStream() : conn.getErrorStream();
        String resp = readAll(is);
        if (code >= 200 && code < 300) {
            return resp;
        }
        throw new IOException("HTTP " + code + ": " + resp);
    }

    private static String readAll(InputStream is) throws IOException {
        if (is == null) return "";
        try (BufferedReader br = new BufferedReader(new InputStreamReader(is, StandardCharsets.UTF_8))) {
            StringBuilder sb = new StringBuilder();
            String line;
            while ((line = br.readLine()) != null) {
                sb.append(line).append('\n');
            }
            return sb.toString();
        }
    }

    // Потокобезопасный блокирующий оконный лимитер запросов
    private static final class RateLimiter {
        private final long windowNanos;
        private final int requestLimit;
        private final ReentrantLock lock = new ReentrantLock();
        private final Condition notFull = lock.newCondition();
        private final Deque<Long> timestamps = new ArrayDeque<>(); // наносекунды

        RateLimiter(TimeUnit unit, int requestLimit) {
            this.windowNanos = unit.toNanos(1);
            this.requestLimit = requestLimit;
        }

        void acquire() throws InterruptedException {
            long now;
            lock.lock();
            try {
                for (;;) {
                    now = System.nanoTime();
                    evictOld(now);
                    if (timestamps.size() < requestLimit) {
                        timestamps.addLast(now);
                        notFull.signalAll();
                        return;
                    }
                    long oldest = timestamps.peekFirst();
                    long waitNanos = windowNanos - (now - oldest);
                    if (waitNanos <= 0) {
                        continue;
                    }
                    notFull.awaitNanos(waitNanos);
                }
            } finally {
                lock.unlock();
            }
        }

        private void evictOld(long now) {
            long threshold = now - windowNanos;
            while (!timestamps.isEmpty() && timestamps.peekFirst() < threshold) {
                timestamps.removeFirst();
            }
        }
    }

    // Минимальная JSON-сериализация для DTO ниже (без внешних зависимостей)
    private static final class Json {
        static String serialize(Document doc) {
            StringBuilder sb = new StringBuilder();
            sb.append('{');
            // поля верхнего уровня документа
            append(sb, "description", serialize(doc.description)); sb.append(',');
            append(sb, "doc_id", quote(doc.doc_id)); sb.append(',');
            append(sb, "doc_status", quote(doc.doc_status)); sb.append(',');
            append(sb, "doc_type", quote(doc.doc_type)); sb.append(',');
            append(sb, "importRequest", String.valueOf(doc.importRequest)); sb.append(',');
            append(sb, "owner_inn", quote(doc.owner_inn)); sb.append(',');
            append(sb, "participant_inn", quote(doc.participant_inn)); sb.append(',');
            append(sb, "producer_inn", quote(doc.producer_inn)); sb.append(',');
            append(sb, "production_date", quote(doc.production_date)); sb.append(',');
            append(sb, "production_type", quote(doc.production_type)); sb.append(',');
            append(sb, "products", serializeProducts(doc.products)); sb.append(',');
            append(sb, "reg_date", quote(doc.reg_date)); sb.append(',');
            append(sb, "reg_number", quote(doc.reg_number));
            sb.append('}');
            return sb.toString();
        }

        private static String serializeProducts(List<Product> items) {
            StringBuilder sb = new StringBuilder();
            sb.append('[');
            if (items != null) {
                for (int i = 0; i < items.size(); i++) {
                    if (i > 0) sb.append(',');
                    sb.append(serialize(items.get(i)));
                }
            }
            sb.append(']');
            return sb.toString();
        }

        private static String serialize(Product p) {
            StringBuilder sb = new StringBuilder();
            sb.append('{');
            append(sb, "certificate_document", quote(p.certificate_document)); sb.append(',');
            append(sb, "certificate_document_date", quote(p.certificate_document_date)); sb.append(',');
            append(sb, "certificate_document_number", quote(p.certificate_document_number)); sb.append(',');
            append(sb, "owner_inn", quote(p.owner_inn)); sb.append(',');
            append(sb, "producer_inn", quote(p.producer_inn)); sb.append(',');
            append(sb, "production_date", quote(p.production_date)); sb.append(',');
            append(sb, "tnved_code", quote(p.tnved_code)); sb.append(',');
            append(sb, "uit_code", quote(p.uit_code)); sb.append(',');
            append(sb, "uitu_code", quote(p.uitu_code));
            sb.append('}');
            return sb.toString();
        }

        private static void append(StringBuilder sb, String name, String value) {
            sb.append('"').append(escape(name)).append('"').append(':').append(value);
        }

        private static String quote(String s) {
            if (s == null) return "null";
            return '"' + escape(s) + '"';
        }

        private static String escape(String s) {
            if (s == null) return "";
            StringBuilder sb = new StringBuilder(s.length() + 16);
            for (int i = 0; i < s.length(); i++) {
                char c = s.charAt(i);
                switch (c) {
                    case '"': sb.append("\\\""); break;
                    case '\\': sb.append("\\\\"); break;
                    case '\n': sb.append("\\n"); break;
                    case '\r': sb.append("\\r"); break;
                    case '\t': sb.append("\\t"); break;
                    default:
                        if (c < 0x20) {
                            sb.append(String.format("\\u%04x", (int)c));
                        } else {
                            sb.append(c);
                        }
                }
            }
            return sb.toString();
        }
    }

    // DTO ниже — упрощённые структуры согласно документации ЧЗ для ввод в оборот РФ
    public static final class Document {
        public Description description; // вложенный объект
        public String doc_id;
        public String doc_status;
        public String doc_type; // например, "LP_INTRODUCE_GOODS"
        public boolean importRequest;
        public String owner_inn;
        public String participant_inn;
        public String producer_inn;
        public String production_date; // ISO-8601 yyyy-MM-dd
        public String production_type; // "OWN_PRODUCTION"
        public List<Product> products = new ArrayList<>();
        public String reg_date; // yyyy-MM-dd
        public String reg_number;
    }

    public static final class Description {
        public String participantInn;
    }

    public static final class Product {
        public String certificate_document;
        public String certificate_document_date; // yyyy-MM-dd
        public String certificate_document_number;
        public String owner_inn;
        public String producer_inn;
        public String production_date; // yyyy-MM-dd
        public String tnved_code;
        public String uit_code;
        public String uitu_code;
    }

    /**
     * Пример использования:
     * CrptApi api = new CrptApi(TimeUnit.SECONDS, 5);
     * CrptApi.Document doc = new CrptApi.Document();
     * // ... заполнить doc ...
     * String resp = api.createDocument(doc, Base64.getEncoder().encodeToString(new byte[]{1,2,3}));
     */
}


