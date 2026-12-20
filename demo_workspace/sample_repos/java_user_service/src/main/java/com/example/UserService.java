package com.example;

public class UserService {
    public String findUser(String userId) {
        return "legacy-user-" + userId;
    }
}
