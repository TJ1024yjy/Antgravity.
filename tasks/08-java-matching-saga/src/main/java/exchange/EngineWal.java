package exchange;

import java.io.BufferedOutputStream;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.locks.ReentrantLock;
import java.util.zip.CRC32;

/**
 * Append-only CRC32-checked Write-Ahead Log for deterministic MatchingEngine replay.
 * Lock level: Level 3 (leaf lock, never acquires SymbolOrderBook or AccountLedger locks).
 */
final class EngineWal implements AutoCloseable {

    sealed interface WalEntry permits RegEntry, DepEntry, OrdEntry, CanEntry, ModEntry {}

    record RegEntry(String symbol) implements WalEntry {}

    record DepEntry(String userId, String asset, long amount) implements WalEntry {}

    record OrdEntry(OrderRequest request) implements WalEntry {}

    record CanEntry(String symbol, String orderId) implements WalEntry {}

    record ModEntry(String symbol, String orderId, long newPriceTicks, long newQuantity) implements WalEntry {}

    private final ReentrantLock lock = new ReentrantLock();
    private final BufferedOutputStream out;
    private final StringBuilder buf = new StringBuilder(256);
    private final CRC32 crc = new CRC32();
    private boolean closed = false;

    EngineWal(Path walPath) {
        try {
            Path parent = walPath.toAbsolutePath().getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            this.out = new BufferedOutputStream(
                    Files.newOutputStream(walPath, StandardOpenOption.CREATE, StandardOpenOption.APPEND),
                    65536
            );
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to open WAL: " + walPath, e);
        }
    }

    static List<WalEntry> readAll(Path walPath) {
        List<WalEntry> entries = new ArrayList<>();
        if (!Files.exists(walPath)) {
            return entries;
        }
        try (BufferedReader reader = Files.newBufferedReader(walPath, StandardCharsets.UTF_8)) {
            CRC32 check = new CRC32();
            String line;
            while ((line = reader.readLine()) != null) {
                if (line.isEmpty()) {
                    continue;
                }
                int tab = line.indexOf('\t');
                if (tab <= 0) {
                    continue; // ignore torn/corrupt line
                }
                String crcHex = line.substring(0, tab);
                String payload = line.substring(tab + 1);
                long expectedCrc;
                try {
                    expectedCrc = Long.parseLong(crcHex, 16);
                } catch (NumberFormatException ex) {
                    continue;
                }
                check.reset();
                byte[] payloadBytes = payload.getBytes(StandardCharsets.UTF_8);
                check.update(payloadBytes, 0, payloadBytes.length);
                if (check.getValue() != expectedCrc) {
                    continue; // ignore torn/corrupt line
                }
                WalEntry entry = parsePayload(payload);
                if (entry != null) {
                    entries.add(entry);
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read WAL: " + walPath, e);
        }
        return entries;
    }

    void appendRegister(String symbol) {
        lock.lock();
        try {
            buf.setLength(0);
            buf.append("REG\t");
            appendEscaped(buf, symbol);
            writeLocked();
        } finally {
            lock.unlock();
        }
    }

    void appendDeposit(String userId, String asset, long amount) {
        lock.lock();
        try {
            buf.setLength(0);
            buf.append("DEP\t");
            appendEscaped(buf, userId);
            buf.append('\t');
            appendEscaped(buf, asset);
            buf.append('\t').append(amount);
            writeLocked();
        } finally {
            lock.unlock();
        }
    }

    void appendSubmit(
            String orderId,
            String userId,
            String symbol,
            Side side,
            OrderType type,
            long priceTicks,
            long quantity,
            StpMode stpMode
    ) {
        lock.lock();
        try {
            buf.setLength(0);
            buf.append("ORD\t");
            appendEscaped(buf, orderId);
            buf.append('\t');
            appendEscaped(buf, userId);
            buf.append('\t');
            appendEscaped(buf, symbol);
            buf.append('\t').append(side.name())
               .append('\t').append(type.name())
               .append('\t').append(priceTicks)
               .append('\t').append(quantity)
               .append('\t').append(stpMode.name());
            writeLocked();
        } finally {
            lock.unlock();
        }
    }

    void appendCancel(String symbol, String orderId) {
        lock.lock();
        try {
            buf.setLength(0);
            buf.append("CAN\t");
            appendEscaped(buf, symbol);
            buf.append('\t');
            appendEscaped(buf, orderId);
            writeLocked();
        } finally {
            lock.unlock();
        }
    }

    void appendModify(String symbol, String orderId, long newPriceTicks, long newQuantity) {
        lock.lock();
        try {
            buf.setLength(0);
            buf.append("MOD\t");
            appendEscaped(buf, symbol);
            buf.append('\t');
            appendEscaped(buf, orderId);
            buf.append('\t').append(newPriceTicks)
               .append('\t').append(newQuantity);
            writeLocked();
        } finally {
            lock.unlock();
        }
    }

    private void writeLocked() {
        if (closed) {
            return;
        }
        byte[] payloadBytes = buf.toString().getBytes(StandardCharsets.UTF_8);
        crc.reset();
        crc.update(payloadBytes, 0, payloadBytes.length);
        String prefix = Long.toHexString(crc.getValue()) + "\t";
        try {
            out.write(prefix.getBytes(StandardCharsets.UTF_8));
            out.write(payloadBytes);
            out.write('\n');
            out.flush();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to append WAL entry", e);
        }
    }

    @Override
    public void close() {
        lock.lock();
        try {
            if (!closed) {
                closed = true;
                out.flush();
                out.close();
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to close WAL", e);
        } finally {
            lock.unlock();
        }
    }

    private static WalEntry parsePayload(String payload) {
        String[] parts = payload.split("\t", -1);
        if (parts.length < 2) {
            return null;
        }
        try {
            return switch (parts[0]) {
                case "REG" -> parts.length == 2 ? new RegEntry(unescape(parts[1])) : null;
                case "DEP" -> parts.length == 4
                        ? new DepEntry(unescape(parts[1]), unescape(parts[2]), Long.parseLong(parts[3]))
                        : null;
                case "ORD" -> parts.length == 9
                        ? new OrdEntry(new OrderRequest(
                                unescape(parts[1]),
                                unescape(parts[2]),
                                unescape(parts[3]),
                                Side.valueOf(parts[4]),
                                OrderType.valueOf(parts[5]),
                                Long.parseLong(parts[6]),
                                Long.parseLong(parts[7]),
                                StpMode.valueOf(parts[8])))
                        : null;
                case "CAN" -> parts.length == 3
                        ? new CanEntry(unescape(parts[1]), unescape(parts[2]))
                        : null;
                case "MOD" -> parts.length == 5
                        ? new ModEntry(
                                unescape(parts[1]),
                                unescape(parts[2]),
                                Long.parseLong(parts[3]),
                                Long.parseLong(parts[4]))
                        : null;
                default -> null;
            };
        } catch (RuntimeException ex) {
            return null;
        }
    }

    static void appendEscaped(StringBuilder sb, String s) {
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '\\' -> sb.append("\\\\");
                case '\t' -> sb.append("\\t");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                default -> sb.append(c);
            }
        }
    }

    static String unescape(String s) {
        int idx = s.indexOf('\\');
        if (idx < 0) {
            return s;
        }
        StringBuilder sb = new StringBuilder(s.length());
        sb.append(s, 0, idx);
        for (int i = idx; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == '\\' && i + 1 < s.length()) {
                char next = s.charAt(++i);
                switch (next) {
                    case '\\' -> sb.append('\\');
                    case 't' -> sb.append('\t');
                    case 'n' -> sb.append('\n');
                    case 'r' -> sb.append('\r');
                    default -> {
                        sb.append('\\');
                        sb.append(next);
                    }
                }
            } else {
                sb.append(c);
            }
        }
        return sb.toString();
    }
}
