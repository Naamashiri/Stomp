#!/usr/bin/env python3
"""
Basic Python Server for STOMP Assignment – Stage 3.3

IMPORTANT:
DO NOT CHANGE the server name or the basic protocol.
Students should EXTEND this server by implementing
the methods below.
"""

import socket
import sys
import threading
import sqlite3
import os

SERVER_NAME = "STOMP_PYTHON_SQL_SERVER"  # DO NOT CHANGE!
DB_FILE = "stomp_server.db"              # DO NOT CHANGE!

def recv_null_terminated(sock: socket.socket) -> str:
    data = b""
    while True:
        chunk = sock.recv(1024)
        if not chunk:
            return ""
        data += chunk
        if b"\0" in data:
            msg, _ = data.split(b"\0", 1)
            return msg.decode("utf-8", errors="replace")

def init_database():
    """
    Initialize the database with the required tables.
    """
    try:
        with sqlite3.connect(DB_FILE) as conn:
            cursor = conn.cursor()
            
            # 1. Users Table [cite: 272]
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS users (
                    username TEXT PRIMARY KEY,
                    password TEXT NOT NULL
                )
            ''')
            
            # 2. Logins Table (History) [cite: 273, 274]
            # שומרים מתי נכנס ומתי יצא
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS logins (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    username TEXT NOT NULL,
                    login_time TEXT NOT NULL,
                    logout_time TEXT,
                    FOREIGN KEY(username) REFERENCES users(username)
                )
            ''')
            
            # 3. Files Table (Reported files) [cite: 275]
            # שומרים מי דיווח על איזה קובץ ומתי
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS files (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    username TEXT NOT NULL,
                    filename TEXT NOT NULL,
                    timestamp TEXT,
                    FOREIGN KEY(username) REFERENCES users(username)
                )
            ''')
            
            conn.commit()
            print(f"[{SERVER_NAME}] Database initialized successfully.")
    except Exception as e:
        print(f"[{SERVER_NAME}] Error initializing database: {e}")

def execute_sql_command(sql_command: str) -> str:
    """
    Executes INSERT, UPDATE, DELETE commands.
    Returns "done" on success or error message.
    """
    try:
        # פותחים חיבור חדש לכל פקודה כדי למנוע בעיות Threading
        with sqlite3.connect(DB_FILE) as conn:
            cursor = conn.cursor()
            cursor.execute(sql_command)
            conn.commit()
            return "done"
    except sqlite3.Error as e:
        return f"error: {e}"

def execute_sql_query(sql_query: str) -> str:
    """
    Executes SELECT queries.
    Returns string representation of the result or error message.
    """
    try:
        with sqlite3.connect(DB_FILE) as conn:
            cursor = conn.cursor()
            cursor.execute(sql_query)
            rows = cursor.fetchall()
            
            if not rows:
                return ""
            
            # המרת התוצאות לפורמט סטרינג כדי לשלוח חזרה ל-Java
            # כל שורה מופרדת ב-\n וכל שדה ברווח או פסיק (לבחירתך)
            # כאן נשתמש בפורמט פשוט: user|pass\nuser2|pass2
            result_lines = []
            for row in rows:
                # המרת כל שדה למחרוזת וחיבור עם רווח
                line = " ".join(str(item) for item in row)
                result_lines.append(line)
            
            return "\n".join(result_lines)
            
    except sqlite3.Error as e:
        return f"error: {e}"

def handle_client(client_socket: socket.socket, addr):
    print(f"[{SERVER_NAME}] Client connected from {addr}")

    try:
        while True:
            message = recv_null_terminated(client_socket)
            if message == "":
                break

            print(f"[{SERVER_NAME}] Received: {message}")

            # לוגיקה לזיהוי סוג הפקודה
            # אם זה SELECT זו שאילתה שמחזירה מידע
            # אחרת (INSERT/UPDATE/DELETE) זו פקודה ביצועית
            
            msg_upper = message.strip().upper()
            response = ""

            if msg_upper.startswith("SELECT") or msg_upper.startswith("WITH"): 
                 # WITH support for recursive queries if needed
                response = execute_sql_query(message)
            else:
                response = execute_sql_command(message)

            # שליחת התשובה חזרה ללקוח (Java Server)
            # חשוב להוסיף את תו ה-Null בסוף
            client_socket.sendall((response + "\0").encode("utf-8"))

    except Exception as e:
        print(f"[{SERVER_NAME}] Error handling client {addr}: {e}")
    finally:
        try:
            client_socket.close()
        except Exception:
            pass
        print(f"[{SERVER_NAME}] Client {addr} disconnected")

def start_server(host="127.0.0.1", port=7778):
    # קודם כל מאתחלים את הדאטה-בייס
    init_database()

    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

    try:
        server_socket.bind((host, port))
        server_socket.listen(5)
        print(f"[{SERVER_NAME}] Server started on {host}:{port}")
        print(f"[{SERVER_NAME}] Waiting for connections...")

        while True:
            client_socket, addr = server_socket.accept()
            t = threading.Thread(
                target=handle_client,
                args=(client_socket, addr),
                daemon=True
            )
            t.start()

    except KeyboardInterrupt:
        print(f"\n[{SERVER_NAME}] Shutting down server...")
    finally:
        try:
            server_socket.close()
        except Exception:
            pass

if __name__ == "__main__":
    port = 7778
    if len(sys.argv) > 1:
        raw_port = sys.argv[1].strip()
        try:
            port = int(raw_port)
        except ValueError:
            print(f"Invalid port '{raw_port}', falling back to default {port}")

    start_server(port=port)