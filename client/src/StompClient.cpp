#include "../include/ConnectionHandler.h"
#include "../include/StompProtocol.h"

#include <iostream>
#include <string>
#include <thread>
#include <atomic>
#include <sstream>
#include <memory>

using namespace std;

// פונקציית עזר לפירוק host:port
static bool parseHostPort(const string &hostPort, string &hostOut, short &portOut)
{
    size_t pos = hostPort.find(':');
    if (pos == string::npos)
        return false;

    hostOut = hostPort.substr(0, pos);
    string portStr = hostPort.substr(pos + 1);
    if (hostOut.empty() || portStr.empty())
        return false;

    for (char c : portStr)
        if (c < '0' || c > '9')
            return false;
    int p = stoi(portStr);
    if (p <= 0 || p > 65535)
        return false;

    portOut = (short)p;
    return true;
}

static bool sendPossiblyMultipleFrames(ConnectionHandler &handler, const string &framesBlob)
{
    size_t start = 0;
    while (start < framesBlob.size())
    {
        size_t end = framesBlob.find('\0', start);

        string oneFrame;
        if (end == string::npos)
        {
            oneFrame = framesBlob.substr(start);
            start = framesBlob.size();
        }
        else
        {
            oneFrame = framesBlob.substr(start, end - start);
            start = end + 1;
        }

        if (oneFrame.empty())
            continue;

        if (!handler.sendFrameAscii(oneFrame, '\0'))
            return false;
    }
    return true;
}

int main(int argc, char *argv[])
{
    (void)argc;
    (void)argv;

    StompProtocol protocol;
    atomic<bool> terminate(false);
    
    // מצביע חכם שינהל את החיבור
    unique_ptr<ConnectionHandler> handler;
    bool socketOpen = false;

    thread readerThread;

    // למדה לעצירת הכל
    auto stopAll = [&]()
    {
        terminate.store(true);
        if (handler)
            handler->close();
    };

    // למדה להפעלת הת'רד המקשיב לשרת
    auto startReaderThread = [&]()
    {
        readerThread = thread([&]()
        {
            while (!terminate.load()) {
                string frame;
                if (!handler || !handler->getFrameAscii(frame, '\0')) {
                    stopAll();
                    break;
                }

                bool keepRunning = protocol.processServerFrame(frame);
                if (!keepRunning) { 
                    stopAll();
                    break;
                }
            } 
        });
    };

    string line;
    while (!terminate.load() && getline(cin, line))
    {
        if (line.empty())
            continue;

        stringstream ss(line);
        string cmd;
        ss >> cmd;

        if (cmd == "login")
        {
            if (socketOpen)
            {
                cout << "The client is already logged in, log out before trying again" << endl;
                continue;
            }

            string hostPort, user, pass;
            ss >> hostPort >> user >> pass;

            string host;
            short port;
            if (!parseHostPort(hostPort, host, port))
            {
                cout << "Error: bad host:port. Use: login host:port user pass" << endl;
                continue;
            }

            handler.reset(new ConnectionHandler(host, port));

            if (!handler->connect())
            {
                cout << "Could not connect to server" << endl;
                continue;
            }

            socketOpen = true;

            string connectFrame = protocol.processKeyboardCommand(line);
            if (!connectFrame.empty())
            {
                if (!handler->sendFrameAscii(connectFrame, '\0'))
                {
                    cout << "Failed to send CONNECT" << endl;
                    stopAll();
                    break;
                }
            }

            // הפעלת הת'רד רק אחרי שיש חיבור
            startReaderThread();
            continue;
        }

        // טיפול בשאר הפקודות (לא login)
        if (!socketOpen || !handler)
        {
            cout << "Please login first" << endl;
            continue;
        }

        string framesToSend = protocol.processKeyboardCommand(line);
        if (!framesToSend.empty())
        {
            if (!sendPossiblyMultipleFrames(*handler, framesToSend))
            {
                cout << "Failed sending to server" << endl;
                stopAll();
                break;
            }
        }
    }

    // יציאה מסודרת
    stopAll();

    if (readerThread.joinable())
        readerThread.join();
    
    handler.reset(); // שחרור הזיכרון (קורה אוטומטית אבל ליתר ביטחון)

    return 0;
}