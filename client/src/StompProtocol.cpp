#include "../include/ConnectionHandler.h"
#include "../include/StompProtocol.h"

#include "../include/event.h"
#include <string>
#include <vector>
#include <map>
#include <iostream>
#include <sstream>
#include <fstream>
#include <algorithm>
using namespace std;
StompProtocol::StompProtocol()
    : receiptMap(),
      gameReports(),
      channelToSubId(),
      currentUser(""),
      nextSubId(1),
      nextRcptId(1),
      connected(false) {}

bool StompProtocol::processServerFrame(const string &frame)
{
    cerr << "FRAME=[" << frame << "]\n";

    ParsedFrame pf = parseFrame(frame);
    string command = pf.command;

  

    command.erase(std::remove(command.begin(), command.end(), '\r'), command.end());
    command.erase(std::remove(command.begin(), command.end(), '\n'), command.end());
    command.erase(std::remove(command.begin(), command.end(), ' '), command.end());

    if (command == "CONNECTED")
    {
        connected = true;
        cout << "Login successful" << endl;
        return true;
    }
    
    if (command == "RECEIPT")
    {
        string rId = getHeaderValue(pf, "receipt-id");
        int rid = toIntSafe(rId);
        return handleReceipt(rid);
    }
    else if (command == "ERROR")
    {
        cout << frame << endl; // הדפסת הודעת שגיאה
        connected = false;
        return false;
    }
    else if (command == "MESSAGE")
    {
        return handleMessage(frame, pf);
    }

    return true;
}

string StompProtocol::processKeyboardCommand(const string &line)
{
    istringstream ss(line);
    string command;
    ss >> command;
    if (command == "login")
    {
        if (connected)
        {
            cout << "The client is already logged in, log out before trying again" << endl;
            return "";
        }
        string hostPort, user, pass;
        ss >> hostPort >> user >> pass;

        currentUser = user;

        string frame = "";
        frame += "CONNECT\n";
        frame += "accept-version:1.2\n";
        frame += "host:stomp.cs.bgu.ac.il\n";
        frame += "login:" + user + "\n";
        frame += "passcode:" + pass + "\n\n";
        return frame;
    }

    if (!connected)
    {
        cout << "Please login first" << endl;
        return "";
    }

    // ---------- join <topic> ----------
    if (command == "join")
    {
        string topic;
        ss >> topic;
        if (topic.empty())
            return "";

        // subId unique per client
        int subId = nextSubId++;
        channelToSubId[topic] = subId;

        int receipt = nextReceiptId();
        rememberReceipt(receipt, ReceiptType::JOIN, topic);

        string frame = "";
        frame += "SUBSCRIBE\n";
        frame += "destination:/" + topic + "\n";
        frame += "id:" + to_string(subId) + "\n";
        frame += "receipt:" + to_string(receipt) + "\n\n";
        frame += '\0';
        return frame;
    }

    // ---------- exit <topic> ----------
    if (command == "exit")
    {
        string topic;
        ss >> topic;
        if (topic.empty())
            return "";

        auto it = channelToSubId.find(topic);
        if (it == channelToSubId.end())
        {
            cout << "You are not subscribed to " << topic << endl;
            return "";
        }

        int subId = it->second;

        int receipt = nextReceiptId();
        rememberReceipt(receipt, ReceiptType::EXIT, topic);

        string frame = "";
        frame += "UNSUBSCRIBE\n";
        frame += "id:" + to_string(subId) + "\n";
        frame += "receipt:" + to_string(receipt) + "\n\n";
        frame += '\0';
        return frame;
    }

    // ---------- report <filePath> ----------
    if (command == "report")
    {
        string filePath;
        ss >> filePath;
        if (filePath.empty())
            return "";

        names_and_events nne = parseEventsFile(filePath);
        string topic = nne.team_a_name + "_" + nne.team_b_name;

        string allFrames = "";
        for (const Event &ev : nne.events)
        {
            string body = buildReportBody(currentUser, nne.team_a_name, nne.team_b_name, ev);

            string frame = "";
            frame += "SEND\n";
            frame += "destination:/" + topic + "\n\n";
            frame += body;
            frame += '\0';

            allFrames += frame;
        }
        return allFrames;
    }

    // ---------- summary <gameName> <userName> <filePath> ----------
    if (command == "summary")
    {
        return handleSummary(ss); // מקומי
    }

    // ---------- logout ----------
    if (command == "logout")
    {
        int receipt = nextReceiptId();
        rememberReceipt(receipt, ReceiptType::LOGOUT, "");

        string frame = "";
        frame += "DISCONNECT\n";
        frame += "receipt:" + to_string(receipt) + "\n\n";
        frame += '\0';
        return frame;
    }

    return "";

    return "";
}

bool StompProtocol::handleMessage(const string &frame, const ParsedFrame &pf)
{
    cout << frame << endl;
    string dest = getHeaderValue(pf, "destination");

    string gameName = dest;

    if (!gameName.empty() && gameName[0] == '/')
        gameName = gameName.substr(1);

    // פרסור body -> (user, Event)
    pair<string, Event> result = parseEventFromMessageBody(pf.body);
    string user = result.first;
    Event event = result.second;

    if (!user.empty() && !gameName.empty())
    {
        gameReports[gameName][user].push_back(event);
    }
    return true;
}
string StompProtocol::handleSummary(istringstream &ss)
{
    string gameName, userName, filePath;
    ss >> gameName >> userName >> filePath;

    std::vector<Event> eventsCopy;

    if (gameReports.find(gameName) == gameReports.end() ||
        gameReports[gameName].find(userName) == gameReports[gameName].end())
    {
        std::cout << "Error: No reports found for " << gameName
                  << " from user " << userName << std::endl;
        return ""; 
    }

    eventsCopy = gameReports[gameName][userName];

    if (eventsCopy.empty())
    {
        std::cout << "No events to report." << std::endl;
        return "";
    }

    std::sort(eventsCopy.begin(), eventsCopy.end(), eventComparator);

    std::map<std::string, std::string> generalStats;
    std::map<std::string, std::string> teamAStats;
    std::map<std::string, std::string> teamBStats;

    calculateGameStats(eventsCopy, generalStats, teamAStats, teamBStats);
    writeSummaryToFile(filePath, eventsCopy, generalStats, teamAStats, teamBStats);


    return ""; 
}

bool StompProtocol::eventComparator(const Event &a, const Event &b)
{
    return a.get_time() < b.get_time();
}

void StompProtocol::calculateGameStats(const std::vector<Event> &events,
                                       std::map<std::string, std::string> &generalStats,
                                       std::map<std::string, std::string> &teamAStats,
                                       std::map<std::string, std::string> &teamBStats)
{
    for (size_t i = 0; i < events.size(); i++)
    {
        const Event &e = events[i];

        const std::map<std::string, std::string> &g = e.get_game_updates();
        for (auto it = g.begin(); it != g.end(); ++it)
        {
            generalStats[it->first] = it->second;
        }

        const std::map<std::string, std::string> &a = e.get_team_a_updates();
        for (auto it = a.begin(); it != a.end(); ++it)
        {
            teamAStats[it->first] = it->second;
        }

        const std::map<std::string, std::string> &b = e.get_team_b_updates();
        for (auto it = b.begin(); it != b.end(); ++it)
        {
            teamBStats[it->first] = it->second;
        }
    }
}

void StompProtocol::writeSummaryToFile(const std::string &filePath,
                                       const std::vector<Event> &eventsSorted,
                                       const std::map<std::string, std::string> &generalStats,
                                       const std::map<std::string, std::string> &teamAStats,
                                       const std::map<std::string, std::string> &teamBStats)
{
    if (eventsSorted.empty())
        return;

    std::string teamA = eventsSorted[0].get_team_a_name();
    std::string teamB = eventsSorted[0].get_team_b_name();

    std::ofstream out(filePath.c_str()); 
    if (!out.is_open())
    {
        std::cout << "Error: Cannot open file " << filePath << std::endl;
        return;
    }

    out << teamA << " vs " << teamB << "\n";
    out << "Game stats:\n";

    out << "General stats:\n";
    for (auto it = generalStats.begin(); it != generalStats.end(); ++it)
    {
        out << it->first << ": " << it->second << "\n";
    }

    out << teamA << " stats:\n";
    for (auto it = teamAStats.begin(); it != teamAStats.end(); ++it)
    {
        out << it->first << ": " << it->second << "\n";
    }

    out << teamB << " stats:\n";
    for (auto it = teamBStats.begin(); it != teamBStats.end(); ++it)
    {
        out << it->first << ": " << it->second << "\n";
    }

    out << "Game event reports:\n";
    for (size_t i = 0; i < eventsSorted.size(); i++)
    {
        const Event &e = eventsSorted[i];
        out << e.get_time() << " - " << e.get_name() << ":\n";
        out << e.get_discription() << "\n";
    }

    out.close();
}

bool StompProtocol::handleReceipt(int rcptId)
{
    auto it = receiptMap.find(rcptId);
    if (it != receiptMap.end())
    {
        ReceiptInfo info = it->second;
        receiptMap.erase(it);
        switch (info.type)
        {
        case ReceiptType::JOIN:
            cout << "Joined channel " << info.topic << endl;
            return true;
        case ReceiptType::EXIT:
            cout << "Exited channel " << info.topic << endl;
            channelToSubId.erase(info.topic); // מוחקים אחרי קבלה
            return true;
        case ReceiptType::LOGOUT:
            cout << "Log out successful" << endl;
            connected = false;
            channelToSubId.clear();
            receiptMap.clear();
            return false;
        }
    }
    return true;
}

int StompProtocol::nextReceiptId()
{
    int id = nextRcptId;
    nextRcptId++;
    return id;
}
// שמירת הקבלה
void StompProtocol::rememberReceipt(int receiptId, ReceiptType type, const string &topic)
{
    receiptMap[receiptId] = {type, topic};
}

StompProtocol::ParsedFrame StompProtocol::parseFrame(const string &rawIn)
{
    ParsedFrame pf;

    string raw = rawIn;
    raw.erase(remove(raw.begin(), raw.end(), '\r'), raw.end());

    // 2 נמצא את המפריד בין headers ל-body
    size_t sep = raw.find("\n\n");
    string head;
    if (sep == string::npos) {
        head = raw;      // אין body / אין שורה ריקה -> נתייחס להכל כ-head
        pf.body = "";
    } else {
        head = raw.substr(0, sep);
        pf.body = raw.substr(sep + 2);
    }

    // 3נפרק שורות
    istringstream hs(head);
    string line;

    if (!getline(hs, line)) {
        pf.command = "";
        return pf;
    }
    pf.command = line; 

    while (getline(hs, line)) {
        if (line.empty()) break;
        size_t colon = line.find(':');
        if (colon == string::npos) continue; // שורה לא חוקית -> מדלגים
        string key = line.substr(0, colon);
        string val = line.substr(colon + 1);
        pf.headers[key] = val;
    }

    return pf;
}

string StompProtocol::getHeaderValue(const ParsedFrame &pf, const string &key)
{
    auto it = pf.headers.find(key);
    if (it == pf.headers.end())
        return "";
    return it->second;
}

//----- parsing message for summary------

string StompProtocol::trimLine(string s)
{
    if (!s.empty() && s.back() == '\r')
        s.pop_back();

    int i = 0;
    while (i < (int)s.size() && s[i] == ' ')
        i++;
    int j = (int)s.size() - 1;
    while (j >= i && s[j] == ' ')
        j--;
    if (j < i)
        return "";
    return s.substr(i, j - i + 1);
}

bool StompProtocol::parseKeyValue(const string &line, string &key, string &value)
{
    size_t colonPos = line.find(':');
    if (colonPos == string::npos)
        return false;
    key = trimLine(line.substr(0, colonPos));
    value = trimLine(line.substr(colonPos + 1));
    if (!value.empty() && value[0] == ' ')
        value = trimLine(value);
    return true;
}

pair<string, Event> StompProtocol::parseEventFromMessageBody(const string &bodyIn)
{
    string body = bodyIn;
    body.erase(remove(body.begin(), body.end(), '\0'), body.end());

    istringstream in(body);
    string line;

    string section = ""; // "", "general", "team_a", "team_b", "description"

    string user = "";
    string teamA = "";
    string teamB = "";
    string eventName = "";
    int time = 0;

    map<string, string> game_updates;
    map<string, string> team_a_updates;
    map<string, string> team_b_updates;
    string description = "";

    while (getline(in, line))
    {
        line = trimLine(line);
        if (line.empty())
            continue;

        if (line == "general game updates:")
        {
            section = "general";
            continue;
        }
        if (line == "team a updates:")
        {
            section = "team_a";
            continue;
        }
        if (line == "team b updates:")
        {
            section = "team_b";
            continue;
        }
        if (line == "description:")
        {
            section = "description";
            continue;
        }

        if (section == "description")
        {
            if (!description.empty())
                description += "\n";
            description += line;
            continue;
        }

        string key, value;
        if (!parseKeyValue(line, key, value))
            continue;

        if (section == "")
        {
            if (key == "user")
                user = value;
            else if (key == "team a")
                teamA = value;
            else if (key == "team b")
                teamB = value;
            else if (key == "event name")
                eventName = value;
            else if (key == "time")
                time = stoi(value);
        }
        else if (section == "general")
            game_updates[key] = value;
        else if (section == "team_a")
            team_a_updates[key] = value;
        else if (section == "team_b")
            team_b_updates[key] = value;
    }

    Event ev(teamA, teamB, eventName, time, game_updates, team_a_updates, team_b_updates, description);
    return {user, ev};
}

string StompProtocol::buildReportBody(const string &user,
                                      const string &teamA,
                                      const string &teamB,
                                      const Event &ev)
{
    // הפורמט לפי ההנחיות של העבודה
    ostringstream b;
    b << "user: " << user << "\n";
    b << "team a: " << teamA << "\n";
    b << "team b: " << teamB << "\n";
    b << "event name: " << ev.get_name() << "\n";
    b << "time: " << ev.get_time() << "\n";

    b << "general game updates:\n";
    for (auto const &p : ev.get_game_updates())
        b << p.first << ": " << p.second << "\n";

    b << "team a updates:\n";
    for (auto const &p : ev.get_team_a_updates())
        b << p.first << ": " << p.second << "\n";

    b << "team b updates:\n";
    for (auto const &p : ev.get_team_b_updates())
        b << p.first << ": " << p.second << "\n";

    b << "description:\n";
    b << ev.get_discription();

    return b.str();
}

int StompProtocol::toIntSafe(const string &s)
{
    if (s.empty())
        return 0;
    int x = 0;
    for (int i = 0; i < (int)s.size(); i++)
    {
        if (s[i] < '0' || s[i] > '9')
            return 0;
        x = x * 10 + (s[i] - '0');
    }
    return x;
}

bool StompProtocol::getIsConnected()  {
    return connected;
}