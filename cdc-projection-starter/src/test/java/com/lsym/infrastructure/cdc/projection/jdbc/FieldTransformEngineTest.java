package com.lsym.infrastructure.cdc.projection.jdbc;

import com.lsym.infrastructure.cdc.projection.mapping.transform.FieldMapping;
import com.lsym.infrastructure.cdc.projection.mapping.transform.TransformRegistry;
import com.lsym.infrastructure.cdc.projection.jdbc.transform.FieldTransformEngine;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class FieldTransformEngineTest {

    @Test
    void shouldApplyConfiguredTransformChainToIncrementalField() {
        TransformRegistry.register(new com.lsym.infrastructure.cdc.projection.mapping.transform.FieldTransform() {
            @Override
            public String type() {
                return "test-uppercase";
            }

            @Override
            public Object apply(Object input,
                                com.lsym.infrastructure.cdc.projection.mapping.transform.TransformConfig config,
                                com.lsym.infrastructure.cdc.projection.mapping.transform.TransformContext context) {
                return input == null ? null : input.toString().toUpperCase();
            }
        });

        FieldMapping mapping = FieldMapping.builder("delivery_method")
                .source("delivery_method")
                .transform("test-uppercase", Map.of())
                .build();

        Map<String, Object> result = new FieldTransformEngine().apply(
                List.of(mapping), Map.of("delivery_method", "express"), 1L, "O-1");

        assertThat(result).containsEntry("delivery_method", "EXPRESS");
    }
}
