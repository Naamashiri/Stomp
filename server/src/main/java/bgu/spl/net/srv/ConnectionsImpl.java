package bgu.spl.net.srv;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import bgu.spl.net.impl.data.User;

public class ConnectionsImpl<T> implements Connections<T> {

    // username -> User
    private final ConcurrentHashMap<String, User> usersByName = new ConcurrentHashMap<>();

    // connectionId -> username (מי מחובר על החיבור הזה)
    private final ConcurrentHashMap<Integer, String> userByConnId = new ConcurrentHashMap<>();

    // connectionId -> handler (active sockets)
    private final ConcurrentHashMap<Integer, ConnectionHandler<T>> activeHandlers = new ConcurrentHashMap<>();

    // topic -> (connectionId -> subscriptionId)
    public final ConcurrentHashMap<String, ConcurrentHashMap<Integer, String>> topicIdSubid = new ConcurrentHashMap<>();

    // connectionId -> (subscriptionId -> topic)
    private final ConcurrentHashMap<Integer, ConcurrentHashMap<String, String>> idSubidTopic = new ConcurrentHashMap<>();

    // connectionId counter
    private final AtomicInteger connectionIdCounter = new AtomicInteger(0);

    // server unique message-id
    private final AtomicInteger nextMsgId=new AtomicInteger(0);

    // ---------------- Connections interface ----------------

    @Override
    public boolean send(int connectionId, T msg) {
        ConnectionHandler<T> h = activeHandlers.get(connectionId);
        if (h == null)
            return false;
        h.send(msg);
        return true;
    }

    @Override
    public void send(String channel, T msg) {
        ConcurrentHashMap<Integer, String> m = topicIdSubid.get(channel);
        if (m == null)
            return;
        for (Integer id : m.keySet()) {
            send(id, msg);
        }
    }

    @Override
    public void disconnect(int connectionId) {
        activeHandlers.remove(connectionId);

        // להסיר מכל topics שהמשתמש היה רשום אליהם
        ConcurrentHashMap<String, String> subs = idSubidTopic.remove(connectionId);
        if (subs != null) {
            for (String topic : subs.values()) {
                ConcurrentHashMap<Integer, String> m = topicIdSubid.get(topic);
                if (m != null)
                    m.remove(connectionId);
            }
        }

        // logout
        String username = userByConnId.remove(connectionId);
        if (username != null) {
            User u = usersByName.get(username);
            if (u != null) {
                u.logout();
                u.setConnectionId(-1);
            }
        }
    }

    // ---------------- server helper (needed) ----------------

    public int addConnection(ConnectionHandler<T> handler) {
        int id = connectionIdCounter.getAndIncrement(); // 1. יצירת מספר רץ
        activeHandlers.put(id, handler); // 2. שמירה במפה
        return id; // 3. החזרה לשרת
    }

    public void registerUser(int connectionId, String username, String password) {
        usersByName.putIfAbsent(username, new User(connectionId, username, password));
    }

    public void login(int connectionId, String username) {
        User u = usersByName.get(username);
        if (u != null) {
            u.setConnectionId(connectionId);
            u.login();
        }
        userByConnId.put(connectionId, username);
        idSubidTopic.putIfAbsent(connectionId, new ConcurrentHashMap<>());
    }

    // ---------------- protocol helpers (state only) ----------------
    public boolean isLoggedIn(int connectionId) {
        String username = userByConnId.get(connectionId);
        if (username == null)
            return false;
        User u = usersByName.get(username);
        return u != null && u.isLoggedIn() && u.getConnectionId() == connectionId;
    }

    // ----- subscriptions (state only; protocol validates) -----

    public boolean hasSubscriptionId(int connectionId, String subId) {
        ConcurrentHashMap<String, String> m = idSubidTopic.get(connectionId);
        return m != null && m.containsKey(subId);
    }

    public boolean hasDestination(int connectionId, String topic) {
        ConcurrentHashMap<Integer, String> m = topicIdSubid.get(topic);
        return m != null && m.containsKey(connectionId);
    }

    public boolean isSubscribed(int connectionId, String topic) {
        return hasDestination(connectionId, topic);
    }

    public void subscribe(int connectionId, String subscriptionId, String topic) {
        topicIdSubid.putIfAbsent(topic, new ConcurrentHashMap<>());
        idSubidTopic.putIfAbsent(connectionId, new ConcurrentHashMap<>());

        topicIdSubid.get(topic).put(connectionId, subscriptionId);
        idSubidTopic.get(connectionId).put(subscriptionId, topic);
    }

    public void unsubscribe(int connectionId, String subscriptionId) {
        ConcurrentHashMap<String, String> m = idSubidTopic.get(connectionId);
        if (m == null)
            return;

        String topic = m.remove(subscriptionId);
        if (topic == null)
            return;

        ConcurrentHashMap<Integer, String> subs = topicIdSubid.get(topic);
        if (subs != null)
            subs.remove(connectionId);
    }

    public int nextMessageId() {
        return nextMsgId.getAndIncrement();
    }

    public List<Integer> getSubscribersSnapshot(String topic) {
        ConcurrentHashMap<Integer, String> m = topicIdSubid.get(topic);
        if (m == null)
            return new ArrayList<>();
        return new ArrayList<>(m.keySet());
    }

    public String getSubscriptionId(String topic, int targetConnId) {
        ConcurrentHashMap<Integer, String> m = topicIdSubid.get(topic);
        if (m == null)
            return null;
        return m.get(targetConnId);
    }

    public String getPassByName(String username) {
        return usersByName.get(username).password;
    }

    public boolean isUserExists(String username) {
        return usersByName.containsKey(username);
    }

    public String getUsername(int connectionId) {
    return userByConnId.get(connectionId);
}
}
