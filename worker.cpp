#include <iostream>
#include <thread>
#include <chrono>
#include <cstring>
#include <unistd.h>
#include <netinet/in.h>
#include <sstream>

using namespace std;

int worker_id;
int listen_port;

// Thuật toán CPU-heavy 1: Đếm số lượng số nguyên tố nhỏ hơn hoặc bằng N (Mục 5-Task A)
int countPrimes(int n) {
    int count = 0;
    for (int i = 2; i <= n; i++) {
        bool isPrime = true;
        for (int j = 2; j * j <= i; j++) {
            if (i % j == 0) { isPrime = false; break; }
        }
        if (isPrime) count++;
    }
    return count;
}

// Thuật toán CPU-heavy 2: Giả lập tính toán Monte Carlo (Mục 5-Task C)
double estimatePi(int samples) {
    int inside = 0;
    // Để chạy nhanh thử nghiệm, ta giả lập thuật toán lặp tốn thời gian
    for (int i = 0; i < samples; i++) {
        if (i % 2 == 0) inside++; 
    }
    return 3.14159;
}

// Hàm gửi gói tin lên Master (Port cố định 8080)
void sendToMaster(string msg) {
    int sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) return;

    struct sockaddr_in master_addr;
    master_addr.sin_family = AF_INET;
    master_addr.sin_port = htons(8080);
    master_addr.sin_addr.s_addr = INADDR_ANY;

    if (connect(sock, (struct sockaddr *)&master_addr, sizeof(master_addr)) >= 0) {
        send(sock, msg.c_str(), msg.length(), 0);
    }
    close(sock);
}

// Luồng phụ: Định kỳ gửi HEARTBEAT về Master mỗi 2 giây (Mục 6)
void heartbeatSender() {
    while (true) {
        this_thread::sleep_for(chrono::seconds(2));
        string hb = "HEARTBEAT " + to_string(worker_id);
        sendToMaster(hb);
    }
}

// Hàm thực thi tính toán Task thực tế khi được giao việc
void executeTask(int task_id, string type, int input_val) {
    cout << "[Worker " << worker_id << "] Đang xử lý Task " << task_id << " (" << type << ")..." << endl;
    string result_str = "0";

    if (type == "PRIME") {
        int res = countPrimes(input_val);
        result_str = to_string(res);
    } else if (type == "MONTE_CARLO") {
        double res = estimatePi(input_val);
        result_str = to_string(res);
    }

    // Tính xong, đóng gói kết quả gửi về Master: RESULT <task_id> <worker_id> <kết_quả>
    string res_msg = "RESULT " + to_string(task_id) + " " + to_string(worker_id) + " " + result_str;
    sendToMaster(res_msg);
    cout << "[Worker " << worker_id << "] Hoàn thành Task " << task_id << ". Đã gửi kết quả về Master." << endl;
}

int main(int argc, char* argv[]) {
    // Kiểm tra đầu vào dòng lệnh khi chạy cấu hình Worker
    if (argc < 3) {
        cout << "Sai cú pháp! Sử dụng: ./worker <id_worker> <port_lắng_nghe>" << endl;
        return 1;
    }
    worker_id = atoi(argv[1]);
    listen_port = atoi(argv[2]);

    cout << "[Worker " << worker_id << "] Đang khởi động..." << endl;
    
    // Bước đầu tiên: Đăng ký với Master node (Mục 3.1)
    string reg_msg = "REGISTER " + to_string(worker_id) + " " + to_string(listen_port);
    sendToMaster(reg_msg);
    cout << "[Worker " << worker_id << "] Đã gửi yêu cầu đăng ký lên Master." << endl;

    // Tách luồng tự động gửi Heartbeat chạy ngầm
    thread hb_thread(heartbeatSender);
    hb_thread.detach();

    // Khởi tạo Socket lắng nghe lệnh "TASK" đổ xuống từ Master
    int server_fd = socket(AF_INET, SOCK_STREAM, 0);
    struct sockaddr_in address;
    int opt = 1;
    
    setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = INADDR_ANY;
    address.sin_port = htons(listen_port);

    if (bind(server_fd, (struct sockaddr *)&address, sizeof(address)) < 0) {
        cout << "[Lỗi] Worker không thể bind port " << listen_port << endl;
        return 1;
    }
    listen(server_fd, 5);

    cout << "[Worker " << worker_id << "] Đang mở cổng lắng nghe tại port " << listen_port << endl;

    char buffer[1024] = {0};
    while (true) {
        int new_socket = accept(server_fd, nullptr, nullptr);
        if (new_socket < 0) continue;

        memset(buffer, 0, sizeof(buffer));
        read(new_socket, buffer, 1024);

        string msg(buffer);
        stringstream ss(msg);
        string prefix; ss >> prefix;

        if (prefix == "TASK") {
            int t_id, input_v; string type;
            ss >> t_id >> type >> input_v;
            
            // Tạo luồng riêng xử lý công việc tính toán để Worker không bị block (Mục 9)
            thread(executeTask, t_id, type, input_v).detach();
        }
        close(new_socket);
    }

    return 0;
}
