package com.github.kvn299.model.common;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.io.Serializable;

@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class Timestamped<T> implements Serializable {
    private T value;
    private long timestampNs;

    public boolean isOlderThan(long newTs) {
        return newTs >= timestampNs;
    }

    public void updateIfOutdated(T newValue, long newTs) {
        if (!isOlderThan(newTs)) {
            return;
        }
        value = newValue;
        timestampNs = newTs;
    }
}
