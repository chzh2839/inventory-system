package com.inventory.controller;

import com.inventory.dto.request.AuthRequest;
import com.inventory.dto.response.ApiResponse;
import com.inventory.service.AuthService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

@Tag(name = "Auth", description = "인증 API")
@RestController
@RequestMapping("/api/auth")
@RequiredArgsConstructor
public class AuthController {

    private final AuthService authService;

    @Operation(summary = "회원가입")
    @PostMapping("/signup")
    public ApiResponse<Map<String, String>> signUp(@Valid @RequestBody AuthRequest.SignUp request) {
        return ApiResponse.ok(authService.signUp(request));
    }

    @Operation(summary = "로그인 (JWT 발급)")
    @PostMapping("/login")
    public ApiResponse<Map<String, String>> login(@Valid @RequestBody AuthRequest.Login request) {
        return ApiResponse.ok(authService.login(request));
    }
}
