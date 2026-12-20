#include "order_service.h"

std::string OrderService::createOrder(const std::string& user_id) {
    return "ORDER-" + user_id + "-OLD-SDK";
}
