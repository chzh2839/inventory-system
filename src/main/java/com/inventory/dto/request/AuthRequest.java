package com.inventory.dto.request;

import jakarta.validation.constraints.NotBlank;
import lombok.Getter;
import lombok.NoArgsConstructor;

public class AuthRequest {

    @Getter
    @NoArgsConstructor
    public static class Login {
        @NotBlank
        private String username;
        @NotBlank
        private String password;
    }

    @Getter
    @NoArgsConstructor
    public static class SignUp {
        @NotBlank
        private String username;
        @NotBlank
        private String password;
        private String role = "ROLE_VIEWER";
    }
}
