#include <iostream>
#include <vector>
#include <thread>
#include <mutex>
#include <cstring>
#include <unistd.h>
#include <netinet/in.h>
#include <sstream>

using namespace std;

// Cấu trúc lưu thông tin các Worker (Mục 8 trong đồ án)
struct WorkerInfo {
    int worker_id;
    int port;
    bool alive;
    int current_load;
    time_t last_heartbeat;
};

// Cấu trúc lưu thông tin các Task (Mục 8 trong đồ án)
struct Task {
    int task_id;
    string type;
    int input_val;
    string status; // "READY", "RUNNING", "COMPLETED"
    int assigned_worker;
};

// Khai báo các biến dùng chung giữa các luồng
vector<WorkerInfo> workers;
vector<Task> task_queue;
mutex mtx; // Khóa bảo vệ dữ liệu khi chạy đa luồng

// Hàm tìm Worker rảnh nhất (Thuật toán Least Loaded - Mục 3.3)
int getLeastLoadedWorker() {
    int best_idx = -1;
    int min_load = 99999;
    for (size_t i = 0; i < workers.size(); i++) {
        if (workers[i].alive && workers[i].current_load < min_load) {
            min_load = workers[i].current_load;
            best_idx = i;
        }
    }
    return best_idx;
}

// Hàm kết nối Socket để gửi Task xuống cho Worker
void sendTaskToWorker(int port, string msg) {
    int sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) return;

    struct sockaddr_in serv_addr;
    serv_addr.sin_family = AF_INET;
    serv_addr.sin_port = htons(port);
    serv_addr.sin_addr.s_addr = INADDR_ANY;

    if (connect(sock, (struct sockaddr *)&serv_addr, sizeof(serv_addr)) >= 0) {
        send(sock, msg.c_str(), msg.length(), 0);
    }
    close(sock);
}

// Luồng 1: Lắng nghe kết nối từ mạng (Nhận REGISTER, HEARTBEAT, RESULT)
void networkListener() {
    int server_fd = socket(AF_INET, SOCK_STREAM, 0);
    struct sockaddr_in address;
    int opt = 1;
    
    setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = INADDR_ANY;
    address.sin_port = htons(8080); // Cố định Master ở port 8080

    if (bind(server_fd, (struct sockaddr *)&address, sizeof(address)) < 0) {
        cout << "[Lỗi] Không thể bind port 8080 cho Master!" << endl;
        return;
    }
    listen(server_fd, 10);

    char buffer[1024] = {0};
    while (true) {
        int new_socket = accept(server_fd, nullptr, nullptr);
        if (new_socket < 0) continue;

        memset(buffer, 0, sizeof(buffer));
        read(new_socket, buffer, 1024);
        string msg(buffer);

        lock_guard<mutex> lock(mtx); // Khóa dữ liệu lại để xử lý an toàn
        stringstream ss(msg);
        string type;
        ss >> type;

        // Xử lý khi có Worker mới đăng ký
        if (type == "REGISTER") {
            int id, p; ss >> id >> p;
            workers.push_back({id, p, true, 0, time(nullptr)});
            cout << "[Master] Đã đăng ký Worker " << id << " chạy ở port " << p << endl;
        } 
        // Xử lý khi nhận được Heartbeat (Nhịp tim)
        else if (type == "HEARTBEAT") {
            int id; ss >> id;
            for (auto &w : workers) {
                if (w.worker_id == id) {
                    w.last_heartbeat = time(nullptr);
                    w.alive = true;
                    cout << "[Master] Nhận HEARTBEAT từ Worker " << id << endl;
                }
            }
        } 
        // Xử lý khi Worker tính toán xong và trả kết quả về
        else if (type == "RESULT") {
            int t_id, w_id; string res;
            ss >> t_id >> w_id >> res;
            cout << "[Master] Task " << t_id << " đã HOÀN THÀNH bởi Worker " << w_id << ". Kết quả: " << res << endl;
            
            for (auto &t : task_queue) {
                if (t.task_id == t_id) t.status = "COMPLETED";
            }
            for (auto &w : workers) {
                if (w.worker_id == w_id) w.current_load = max(0, w.current_load - 1);
            }
        }
        close(new_socket);
    }
}

// Luồng 2: Bộ điều phối Scheduler (Quét hàng đợi việc định kỳ để giao cho Worker rảnh)
void scheduler() {
    while (true) {
        this_thread::sleep_for(chrono::seconds(1)); // Quét mỗi giây một lần
        lock_guard<mutex> lock(mtx);

        for (auto &t : task_queue) {
            if (t.status == "READY") {
                int w_idx = getLeastLoadedWorker();
                if (w_idx != -1) { // Nếu tìm thấy Worker đang sống
                    t.status = "RUNNING";
                    t.assigned_worker = workers[w_idx].worker_id;
                    workers[w_idx].current_load++;

                    // Tạo chuỗi lệnh gửi đi: TASK <id> <loại_task> <đầu_vào>
                    string cmd = "TASK " + to_string(t.task_id) + " " + t.type + " " + to_string(t.input_val);
                    cout << "[Master] Đang giao Task " << t.task_id << " cho Worker " << workers[w_idx].worker_id << endl;
                    
                    // Tạo một luồng phụ tách biệt để gửi dữ liệu, không làm nghẽn vòng lặp chính
                    thread(sendTaskToWorker, workers[w_idx].port, cmd).detach();
                }
            }
        }
    }
}

// Luồng 3: Giám sát lỗi (Quét xem có Worker nào bị sập nguồn hay tắt ngang không)
void failureMonitor() {
    while (true) {
        this_thread::sleep_for(chrono::seconds(2)); // Quét mỗi 2 giây
        lock_guard<mutex> lock(mtx);
        time_t now = time(nullptr);

        for (auto &w : workers) {
            // Nếu Worker đang sống mà quá 6 giây không thấy gửi Heartbeat (Mục 6)
            if (w.alive && (now - w.last_heartbeat > 6)) { 
                w.alive = false;
                cout << "[CẢNH BÁO] Worker " << w.worker_id << " đã MẤT KẾT NỐI (Timeout)!" << endl;

                // Cơ chế khôi phục lỗi (Mục 7): Thu hồi các Task chạy dở chuyển về READY để phân phối lại
                for (auto &t : task_queue) {
                    if (t.assigned_worker == w.worker_id && t.status == "RUNNING") {
                        t.status = "READY";
                        t.assigned_worker = -1;
                        cout << "[Khôi phục] Đã reset Task " << t.task_id << " về trạng thái READY." << endl;
                    }
                }
                w.current_load = 0;
            }
        }
    }
}

int main() {
    cout << "=== MASTER NODE ĐANG KHỞI CHẠY ===" << endl;

    // Nạp sẵn 3 Task mẫu tốn CPU vào hàng đợi để chạy thử nghiệm (Mục 5)
    // Cấu trúc: { Task_ID, Loại_Task, Giá_trị_đầu_vào, Trạng_thái, Worker_được_giao }
    task_queue.push_back({101, "PRIME", 300000, "READY", -1});       // Đếm số nguyên tố đến 300,000
    task_queue.push_back({102, "MONTE_CARLO", 5000000, "READY", -1}); // Tính Pi với 5 triệu mẫu
    task_queue.push_back({103, "PRIME", 500000, "READY", -1});       // Đếm số nguyên tố đến 500,000

    // Kích hoạt 3 luồng chạy song song
    thread t1(networkListener);
    thread t2(scheduler);
    thread t3(failureMonitor);

    // Giữ chương trình luôn chạy
    t1.join(); t2.join(); t3.join();
    return 0;
}
