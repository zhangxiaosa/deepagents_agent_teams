#ifndef ORDER_SERVICE_H
#define ORDER_SERVICE_H

#include <string>

class OrderService {
public:
    std::string createOrder(const std::string& user_id);
};

#endif
