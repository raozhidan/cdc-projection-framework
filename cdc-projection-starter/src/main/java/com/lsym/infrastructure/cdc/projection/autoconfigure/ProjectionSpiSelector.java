package com.lsym.infrastructure.cdc.projection.autoconfigure;

import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

final class ProjectionSpiSelector {

    private ProjectionSpiSelector() {
    }

    static <T> T select(ConfigurableListableBeanFactory beanFactory,
                        Class<T> spiType,
                        String projectionCode,
                        Function<T, String> projectionCodeExtractor) {
        Map<String, T> beans = beanFactory.getBeansOfType(spiType);
        if (beans.isEmpty()) {
            return null;
        }

        List<Candidate<T>> exactCandidates = new ArrayList<>();
        List<Candidate<T>> globalCandidates = new ArrayList<>();
        for (Map.Entry<String, T> entry : beans.entrySet()) {
            String supportedCode = projectionCodeExtractor.apply(entry.getValue());
            if (supportedCode == null) {
                globalCandidates.add(new Candidate<>(entry.getKey(), entry.getValue()));
            } else if (supportedCode.equals(projectionCode)) {
                exactCandidates.add(new Candidate<>(entry.getKey(), entry.getValue()));
            }
        }

        if (exactCandidates.size() > 1) {
            throw ambiguous(spiType, projectionCode, exactCandidates);
        }
        if (exactCandidates.size() == 1) {
            return exactCandidates.get(0).bean();
        }
        if (globalCandidates.size() > 1) {
            throw ambiguous(spiType, projectionCode, globalCandidates);
        }
        if (globalCandidates.size() == 1) {
            return globalCandidates.get(0).bean();
        }
        return null;
    }

    private static <T> IllegalStateException ambiguous(Class<T> spiType,
                                                       String projectionCode,
                                                       List<Candidate<T>> candidates) {
        List<String> names = new ArrayList<>();
        for (Candidate<T> candidate : candidates) {
            names.add(candidate.name() + "(" + candidate.bean().getClass().getSimpleName() + ")");
        }
        return new IllegalStateException("CDC 投影 SPI Bean 匹配冲突: type="
                + spiType.getSimpleName() + ", projectionCode=" + projectionCode
                + ", candidates=" + names);
    }

    private record Candidate<T>(String name, T bean) {
    }
}
