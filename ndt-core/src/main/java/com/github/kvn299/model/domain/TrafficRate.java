package com.github.kvn299.model.domain;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.io.Serializable;

@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class TrafficRate implements Serializable {
    // Note: gNMI uses uint64 for these counters, but Java has no unsigned 64-bit type,
    // but using Long (signed 64-bit) is safe in practice in this case.
    private Long inBps;
    private Long outBps;
}
