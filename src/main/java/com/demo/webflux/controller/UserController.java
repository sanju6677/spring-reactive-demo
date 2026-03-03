package com.demo.webflux.controller;

import com.demo.webflux.entity.User;
import com.demo.webflux.service.UserService;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.List;

@RestController
@RequestMapping("/users")
public class UserController {

    private final UserService service;

    public UserController(UserService service) {
        this.service = service;
    }

    @PostMapping
    public Mono<User> create(@RequestBody User user) {
        return service.createUser(user);
    }

    @GetMapping
    public Flux<User> getAll() {
        return service.getAllUsers();
    }

    @GetMapping("/{id}")
    public Mono<User> getById(@PathVariable Long id) {
        return service.getUserById(id);
    }

    @PutMapping("/{id}")
    public Mono<User> update(@PathVariable Long id,
                             @RequestBody User user) {
        return service.updateUser(id, user);
    }

    @DeleteMapping("/{id}")
    public Mono<Void> delete(@PathVariable Long id) {
        return service.deleteUser(id);
    }

    @PostMapping("/bulk")
    public Mono<String> bulkInsert(@RequestBody List<User> users) {
        return service.bulkInsert(users);
    }
}