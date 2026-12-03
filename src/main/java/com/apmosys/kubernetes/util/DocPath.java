package com.apmosys.kubernetes.util;

import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Locale;
import java.util.Map;

/**
 * Helpers for reading Metricbeat _source documents and formatting values the way the
 * Kubernetes frontend tables show them.
 *
 * Metricbeat writes the same field in two shapes:
 *   nested  : {"kubernetes": {"node": {"name": "crc"}}}
 *   dotted  : {"kubernetes.node": {"name": "crc"}}
 * get(src, "kubernetes.node.name") finds the value in either shape.
 */
public final class DocPath {

    private static final double MIB = 1024d * 1024d;
    private static final double GIB = MIB * 1024d;

    private DocPath() {
    }

    // ------------------------------------------------------------------ read

    @SuppressWarnings("unchecked")
    public static Object get(Map<String, Object> src, String path) {
        if (src == null || path == null) return null;
        if (src.containsKey(path)) return src.get(path);
        int dot = path.indexOf('.');
        while (dot > 0) {
            Object child = src.get(path.substring(0, dot));
            if (child instanceof Map<?, ?> m) {
                Object v = get((Map<String, Object>) m, path.substring(dot + 1));
                if (v != null) return v;
            }
            dot = path.indexOf('.', dot + 1);
        }
        return null;
    }

    public static String str(Map<String, Object> src, String path) {
        Object v = get(src, path);
        return v == null ? null : String.valueOf(v);
    }

    public static Double num(Map<String, Object> src, String path) {
        Object v = get(src, path);
        if (v instanceof Number n) return n.doubleValue();
        if (v instanceof String s && !s.isBlank()) {
            try {
                return Double.parseDouble(s);
            } catch (NumberFormatException e) {
                return null;
            }
        }
        return null;
    }

    public static Long lng(Map<String, Object> src, String path) {
        Double d = num(src, path);
        return d == null ? null : d.longValue();
    }

    /** kube-state-metrics sends some flags as "true"/"false" strings and some as booleans. */
    public static Boolean bool(Map<String, Object> src, String path) {
        Object v = get(src, path);
        if (v instanceof Boolean b) return b;
        if (v instanceof String s && !s.isBlank()) return Boolean.parseBoolean(s.trim());
        return null;
    }

    @SuppressWarnings("unchecked")
    public static Map<String, Object> map(Map<String, Object> src, String path) {
        Object v = get(src, path);
        return v instanceof Map<?, ?> m ? (Map<String, Object>) m : Map.of();
    }

    /** Parses an ISO timestamp ("2026-05-13T16:01:44.000Z") or epoch seconds. */
    public static Instant instant(Map<String, Object> src, String path) {
        Object v = get(src, path);
        if (v == null) return null;
        if (v instanceof Number n) return Instant.ofEpochSecond(n.longValue());
        try {
            return Instant.parse(String.valueOf(v));
        } catch (DateTimeParseException e) {
            return null;
        }
    }

    // ------------------------------------------------------------------ format

    /** 0.0282 cores -> "28.2 mCores" */
    public static String mCores(Double cores) {
        if (cores == null) return null;
        return trim1(cores * 1000) + " mCores";
    }

    /** bytes -> "71 MiB" (or "1.4 GiB" from 1 GiB up) */
    public static String mem(Double bytes) {
        if (bytes == null) return null;
        if (bytes >= GIB) return trim1(bytes / GIB) + " GiB";
        return trim1(bytes / MIB) + " MiB";
    }

    /** bytes -> "50 GiB" */
    public static String gib(Double bytes) {
        if (bytes == null) return null;
        return trim1(bytes / GIB) + " GiB";
    }

    /** "62 mCores (20.7%)" — the percent part is left out when there is no limit. */
    public static String withPct(String value, Double pct) {
        if (value == null) return null;
        return pct == null ? value : value + " (" + trim1(pct) + "%)";
    }

    /** Same style as the frontend: "16 d 6 h", "6 h 46 min", "29 min 26 s", "12 s". */
    public static String age(Instant since, Instant now) {
        if (since == null || now == null) return null;
        Duration d = Duration.between(since, now);
        if (d.isNegative()) d = Duration.ZERO;
        long days = d.toDays();
        long hours = d.toHoursPart();
        long mins = d.toMinutesPart();
        long secs = d.toSecondsPart();
        if (days > 0) return hours > 0 ? days + " d " + hours + " h" : days + " d";
        if (hours > 0) return mins > 0 ? hours + " h " + mins + " min" : hours + " h";
        if (mins > 0) return secs > 0 ? mins + " min " + secs + " s" : mins + " min";
        return secs + " s";
    }

    /** "running" -> "Running" */
    public static String capitalize(String s) {
        if (s == null || s.isEmpty()) return s;
        return s.substring(0, 1).toUpperCase(Locale.ROOT) + s.substring(1);
    }

    public static Double pct(Double part, Double whole) {
        if (part == null || whole == null || whole <= 0) return null;
        return round1(part * 100.0 / whole);
    }

    public static Double round1(Double v) {
        return v == null ? null : Math.round(v * 10.0) / 10.0;
    }

    public static Double round3(Double v) {
        return v == null ? null : Math.round(v * 1000.0) / 1000.0;
    }

    private static String trim1(double v) {
        double r = Math.round(v * 10.0) / 10.0;
        return r == Math.rint(r) ? String.valueOf((long) r) : String.valueOf(r);
    }
}
