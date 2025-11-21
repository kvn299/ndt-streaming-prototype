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
        return newTs > timestampNs;
    }

    public void updateIfOutdated(T newValue, long newTs) {
        if (!isOlderThan(newTs)) {
            return;
        }
        value = newValue;
        timestampNs = newTs;
    }

    /**
     * Updates the given Timestamped object with a new value and timestamp if the new value is non-null and has a newer timestamp.
     * If the current object is null, a new Timestamped instance is created.
     */
    public static <T> Timestamped<T> updateOrCreate(Timestamped<T> current, T newValue, long newTs) {
        if (newValue == null) {
            return current;
        }
        if (current == null) {
            return new Timestamped<>(newValue, newTs);
        }
        current.updateIfOutdated(newValue, newTs);
        return current;
    }
}
