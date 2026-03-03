package com.demo.webflux.service;

import com.demo.webflux.entity.User;
import com.demo.webflux.repository.UserRepository;
import lombok.RequiredArgsConstructor;
import org.reactivestreams.Publisher;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

@Service
public class UserService {

    private final UserRepository repository;

    public UserService(UserRepository repository) {
        this.repository = repository;
    }

    public Mono<User> createUser(User user) {

        return repository.save(user)
                .flatMap(saved ->
                        sendWelcomeEmail(saved)
                                .thenReturn(saved)
                );
    }


    public Flux<User> getAllUsers() {

        return repository.findAll()
                .flatMap(user -> Mono.fromCallable(() -> user))
                .doOnComplete(() -> System.out.println("Fetched all users"));
    }


    public Mono<User> getUserById(Long id) {

        return repository.findById(id)
                .switchIfEmpty(Mono.error(new RuntimeException("User not found")))
                .doOnSuccess(u -> System.out.println("Fetched user: " + u))
                .doOnError(err -> System.out.println("Fetch error: " + err.getMessage()));
    }


    public Mono<User> updateUser(Long id, User updatedUser) {

        Mono<User> existingMono = repository.findById(id);
        Mono<User> updatedMono = Mono.fromCallable(() -> updatedUser);

        return Mono.zip(existingMono, updatedMono)
                .flatMap(tuple -> {
                    User existing = tuple.getT1();
                    User incoming = tuple.getT2();

                    existing.setName(incoming.getName());
                    existing.setEmail(incoming.getEmail());

                    return repository.save(existing);
                })
                .switchIfEmpty(Mono.error(new RuntimeException("User not found")))
                .doOnSuccess(u -> System.out.println("Updated user: " + u));
    }


    public Mono<Void> deleteUser(Long id) {

        return repository.findById(id)
                .switchIfEmpty(Mono.error(new RuntimeException("User not found")))
                .flatMap(user ->
                        Mono.fromRunnable(() -> System.out.println("Deleting: " + user))
                                .then(repository.delete(user))
                )
                .doOnSuccess(v -> System.out.println("User deleted"))
                .doOnError(err -> System.out.println("Delete error: " + err.getMessage()));
    }


    public Mono<String> bulkInsert(List<User> users) {

        if (users == null || users.isEmpty()) {
            return Mono.error(new RuntimeException("User list cannot be empty"));
        }

        return Flux.fromIterable(users)
                .flatMap(user ->
                        repository.save(user)
                                .doOnSuccess(saved ->
                                        System.out.println("Saved user: " + saved.getName()))
                )
                .collectList()
                .map(savedUsers -> "Inserted " + savedUsers.size() + " users")
                .doOnSuccess(msg -> System.out.println("Bulk insert completed"))
                .doOnError(err -> System.out.println("Bulk insert failed: " + err.getMessage()));
    }

    public Mono<String> sendWelcomeEmail(User user) {

        CompletableFuture<String> emailFuture =
                CompletableFuture.supplyAsync(() -> {
                    try {
                        Thread.sleep(1000);
                    } catch (InterruptedException ignored) {}
                    return "Email sent to " + user.getEmail();
                });

        return Mono.fromFuture(emailFuture)
                .doOnSuccess(System.out::println)
                .doOnError(err -> System.out.println("Email failed"));
    }
}