package bgu.spl.net.impl.stomp;

import bgu.spl.net.api.StompMessagingProtocol;
import bgu.spl.net.srv.Connections;
import bgu.spl.net.srv.ConnectionsImpl;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.Socket;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class StompMessagingProtocolImpl implements StompMessagingProtocol<String> {

    private int connectionId;
    private ConnectionsImpl<String> connectionsImpl;
    private boolean shouldTerminate = false;
    private static final DateTimeFormatter dtf = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    @Override
    public void start(int connectionId, Connections<String> connections) {
        this.connectionId = connectionId;
        if (connections instanceof ConnectionsImpl) {
            this.connectionsImpl = (ConnectionsImpl<String>) connections;
        }
    }

    @Override
    public void process(String message) {
        if (message == null || message.isEmpty())
            return;
        ParsedFrame f = parseFrame(message);
        if (f.command == null) {
            errorAndClose("Malformed frame", null, message);
            return;
        }

        switch (f.command) {
            case "CONNECT":
                handleCONNECT(f);
                break;
            case "SUBSCRIBE":
                handleSUBSCRIBE(f);
                break;
            case "UNSUBSCRIBE":
                handleUNSUBSCRIBE(f);
                break;
            case "SEND":
                handleSEND(f);
                break;
            case "DISCONNECT":
                handleDISCONNECT(f);
                break;
            default:
                errorAndClose("Unknown command", f.headers.get("receipt"), f.raw);
        }
    }

    @Override
    public boolean shouldTerminate() {
        return shouldTerminate;
    }

    // --- SQL Helpers ---
    private String executeSQL(String command) {
        String host = "127.0.0.1";
        int port = 7778;
        try (java.net.Socket socket = new java.net.Socket(host, port);
                java.io.PrintWriter out = new java.io.PrintWriter(socket.getOutputStream(), true);
                java.io.BufferedReader in = new java.io.BufferedReader(
                        new java.io.InputStreamReader(socket.getInputStream()))) {

            // שליחה עם ירידת שורה מפורשת
            out.print(command + "\n");
            out.flush();

            System.out.println("DEBUG: SQL Command sent to socket network");

            if (!command.startsWith("SELECT")) {
                try {
                    Thread.sleep(500);
                } catch (InterruptedException e) {
                }
                return "done";
            }

            StringBuilder res = new StringBuilder();
            String line;
            while ((line = in.readLine()) != null) {
                res.append(line).append("\n");
                if (!in.ready()) {
                    break;
                }
            }
            return res.toString().trim();

        } catch (java.io.IOException e) {
            System.out.println("DEBUG: SQL Server connection error: " + e.getMessage());
            return "error";
        }
    }

    
    private void printSQLReport() {
        System.out.println("--- SQL REPORT START ---");

        // 1. List of registered users
        System.out.println("Registered Users:");
        System.out.println(executeSQL("SELECT username, password FROM users"));

        // 2. Login history
        System.out.println("Login History:");
        System.out.println(executeSQL("SELECT username, login_time, logout_time FROM logins"));

        // 3. File reports
        System.out.println("Reported Files:");
        System.out.println(executeSQL("SELECT username, filename, timestamp FROM files"));

        System.out.println("--- SQL REPORT END ---");
    }

    // --- Handlers ---

    private void handleCONNECT(ParsedFrame f) {
        System.out.println("DEBUG: Entering handleCONNECT"); // בדיקה שנכנסנו לפונקציה

        String login = f.headers.get("login");
        String passcode = f.headers.get("passcode");

        if (login == null || passcode == null) {
            errorAndClose("Missing login or passcode headers", null, f.raw);
            return;
        }

        // בניית פקודת ה-SQL
        String sqlCommand = "INSERT OR IGNORE INTO users (username, password) VALUES ('" + login + "', '" + passcode
                + "');";

        // הדפסה לפני השליחה
        System.out.println("DEBUG: Sending command to SQL: " + sqlCommand);

        // שליחה לשרת ה-SQL
        String result = executeSQL(sqlCommand);

        // הדפסה אחרי קבלת התשובה
        System.out.println("DEBUG: SQL returned result: " + result);

        if (result.equals("done")) {
            System.out.println("DEBUG: Login logic passed, sending CONNECTED frame");

            // יצירת פריים CONNECTED
            String connectedFrame = "CONNECTED\n" +
                    "version:1.2\n" +
                    "\n" +
                    "\u0000";

            connectionsImpl.send(connectionId, connectedFrame);
            System.out.println("DEBUG: CONNECTED frame sent to client!");
        } else {
            System.out.println("DEBUG: Login failed (SQL returned error)");
            errorAndClose("Login failed", null, f.raw);
        }
    }

    private void handleDISCONNECT(ParsedFrame f) {
        String receipt = f.headers.get("receipt");
        if (receipt == null) {
            errorAndClose("Missing receipt header", null, f.raw);
            return;
        }

        String username = connectionsImpl.getUsername(connectionId);

        // Log logout time
        if (username != null) {
            String now = LocalDateTime.now().format(dtf);
            executeSQL("UPDATE logins SET logout_time='" + now + "' WHERE username='" + username
                    + "' AND logout_time IS NULL");
        }

        printSQLReport();
        // ---------------------------------------

        connectionsImpl.send(connectionId, "RECEIPT\nreceipt-id:" + receipt + "\n\n\u0000");
        connectionsImpl.disconnect(connectionId);
        shouldTerminate = true;
    }

    private void handleSEND(ParsedFrame f) {
        String topic = f.headers.get("destination");
        if (topic == null || !connectionsImpl.isSubscribed(connectionId, topic)) {
            errorAndClose("Error in SEND", f.headers.get("receipt"), f.raw);
            return;
        }

        
        String filename = f.headers.get("filename");
        if (filename != null) {
            String username = connectionsImpl.getUsername(connectionId);
            String now = LocalDateTime.now().format(dtf);
            filename = filename.replace("'", ""); // Simple sanitization
            executeSQL("INSERT INTO files (username, filename, timestamp) VALUES ('" + username + "', '" + filename
                    + "', '" + now + "')");
        }

        // Broadcast implementation
        String body = (f.body == null) ? "" : f.body;
        int msgId = connectionsImpl.nextMessageId();
        List<Integer> subs = connectionsImpl.getSubscribersSnapshot(topic);
        for (Integer targetId : subs) {
            String subId = connectionsImpl.getSubscriptionId(topic, targetId);
            if (subId != null) {
                String msg = "MESSAGE\nsubscription:" + subId + "\nmessage-id:" + msgId + "\ndestination:" + topic
                        + "\n\n" + body + "\u0000";
                connectionsImpl.send(targetId, msg);
            }
        }
        receiptIfNeeded(f.headers.get("receipt"));
    }

    // --- Helpers (SUBSCRIBE/UNSUBSCRIBE unchanged) ---
    private void handleSUBSCRIBE(ParsedFrame f) {
        String dest = f.headers.get("destination");
        String id = f.headers.get("id");
        if (dest != null && id != null && !connectionsImpl.hasSubscriptionId(connectionId, id)) {
            connectionsImpl.subscribe(connectionId, id, dest);
            receiptIfNeeded(f.headers.get("receipt"));
        } else {
            errorAndClose("Error in SUBSCRIBE", f.headers.get("receipt"), f.raw);
        }
    }

    private void handleUNSUBSCRIBE(ParsedFrame f) {
        String id = f.headers.get("id");
        if (id != null && connectionsImpl.hasSubscriptionId(connectionId, id)) {
            connectionsImpl.unsubscribe(connectionId, id);
            receiptIfNeeded(f.headers.get("receipt"));
        } else {
            errorAndClose("Error in UNSUBSCRIBE", f.headers.get("receipt"), f.raw);
        }
    }

    private void receiptIfNeeded(String r) {
        if (r != null)
            connectionsImpl.send(connectionId, "RECEIPT\nreceipt-id:" + r + "\n\n\u0000");
    }

    private void errorAndClose(String m, String r, String raw) {
        connectionsImpl.send(connectionId, "ERROR\nmessage:" + m + "\n\n" + (raw != null ? raw : "") + "\u0000");
        connectionsImpl.disconnect(connectionId);
        shouldTerminate = true;
    }

    private ParsedFrame parseFrame(String msg) {
        msg = msg.replace("\u0000", "");
        String[] parts = msg.split("\n\n", 2);
        String[] lines = parts[0].split("\n");
        Map<String, String> headers = new HashMap<>();
        for (int i = 1; i < lines.length; i++) {
            int idx = lines[i].indexOf(':');
            if (idx != -1)
                headers.put(lines[i].substring(0, idx), lines[i].substring(idx + 1));
        }
        return new ParsedFrame(msg, lines[0], headers, parts.length > 1 ? parts[1] : "");
    }

    private static class ParsedFrame {
        final String raw, command, body;
        final Map<String, String> headers;

        ParsedFrame(String r, String c, Map<String, String> h, String b) {
            raw = r;
            command = c;
            headers = h;
            body = b;
        }
    }
}