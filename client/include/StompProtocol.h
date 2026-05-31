#pragma once

#include "../include/event.h"
#include <string>
#include <vector>
#include <map>
#include <sstream>

using namespace std;

class StompProtocol
{
private:
    // ===== Data structures =====

    enum class ReceiptType { JOIN, EXIT, LOGOUT };

    struct ReceiptInfo {
        ReceiptType type;
        string topic;     // רלוונטי ל-join/exit
    };

    struct ParsedFrame {
        string command;
        map<string, string> headers;
        string body;
    };

    // receipt-id -> info
    map<int, ReceiptInfo> receiptMap;

    // gameName -> userName -> list of events
    map<string, map<string, vector<Event>>> gameReports;

    // topic -> subId (כדי לעשות UNSUBSCRIBE)
    map<string, int> channelToSubId;

    string currentUser;

    int nextSubId;
    int nextRcptId;

    bool connected;

public:
    // ===== Ctor =====
    StompProtocol();

    // ===== Main API =====
    bool processServerFrame(const string &frame);
    string processKeyboardCommand(const string &line);
    
private:
    // ===== Receipts =====
    bool handleReceipt(int receiptId);
    int nextReceiptId();
    void rememberReceipt(int receiptId, ReceiptType type, const string &topic);

    // ===== Server frames helpers =====
    bool handleMessage(const string &fullFrame, const ParsedFrame &pf);

    // ===== Summary =====
    string handleSummary(istringstream &ss);

    static bool eventComparator(const Event &a, const Event &b);
    static void calculateGameStats(const vector<Event> &events,
                                   map<string, string> &generalStats,
                                   map<string, string> &teamAStats,
                                   map<string, string> &teamBStats);

    static void writeSummaryToFile(const string &filePath,
                                   const vector<Event> &eventsSorted,
                                   const map<string, string> &generalStats,
                                   const map<string, string> &teamAStats,
                                   const map<string, string> &teamBStats);

    // ===== Frame parsing =====
    static ParsedFrame parseFrame(const string &raw);
    static string getHeaderValue(const ParsedFrame &pf, const string &key);

    // ===== Parse MESSAGE body -> Event (for summary) =====
    static string trimLine(string s);
    static bool parseKeyValue(const string &line, string &key, string &value);
    static pair<string, Event> parseEventFromMessageBody(const string &bodyIn);

    // ===== Report body builder =====
    static string buildReportBody(const string &user,
                                  const string &teamA,
                                  const string &teamB,
                                  const Event &ev);

    static int toIntSafe(const string &s);
    
    public: bool getIsConnected();


    
};