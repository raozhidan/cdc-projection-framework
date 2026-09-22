package pi.bullet.cdc.projection.jdbc;

import pi.bullet.cdc.projection.mapping.transform.FieldMapping;
import pi.bullet.cdc.projection.mapping.transform.TransformRegistry;
import pi.bullet.cdc.projection.jdbc.transform.FieldTransformEngine;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class FieldTransformEngineTest {

    @Test
    void shouldApplyConfiguredTransformChainToIncrementalField() {
        TransformRegistry.register(new pi.bullet.cdc.projection.mapping.transform.FieldTransform() {
            @Override
            public String type() {
                return "test-uppercase";
            }

            @Override
            public Object apply(Object input,
                                pi.bullet.cdc.projection.mapping.transform.TransformConfig config,
                                pi.bullet.cdc.projection.mapping.transform.TransformContext context) {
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
