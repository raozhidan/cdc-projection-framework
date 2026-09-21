package com.lsym.infrastructure.cdc.projection.autoconfigure;

import com.lsym.infrastructure.cdc.projection.mapping.ir.SourceBinding;
import com.lsym.infrastructure.cdc.projection.mapping.ir.TargetNode;
import com.lsym.infrastructure.cdc.projection.spi.MergeResolver;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ProjectionSpiSelectorTest {

    @Test
    void returnsNullWhenNoBeansRegistered() {
        DefaultListableBeanFactory beanFactory = new DefaultListableBeanFactory();

        MergeResolver selected = ProjectionSpiSelector.select(
                beanFactory, MergeResolver.class, "order", MergeResolver::projectionCode);

        assertThat(selected).isNull();
    }

    @Test
    void returnsGlobalBeanWhenSingleGlobalRegistered() {
        DefaultListableBeanFactory beanFactory = new DefaultListableBeanFactory();
        MergeResolver global = resolver(null);
        beanFactory.registerSingleton("globalResolver", global);

        MergeResolver selected = ProjectionSpiSelector.select(
                beanFactory, MergeResolver.class, "order", MergeResolver::projectionCode);

        assertThat(selected).isSameAs(global);
    }

    @Test
    void returnsExactBeanWhenProjectionMatches() {
        DefaultListableBeanFactory beanFactory = new DefaultListableBeanFactory();
        MergeResolver exact = resolver("order");
        beanFactory.registerSingleton("orderResolver", exact);

        MergeResolver selected = ProjectionSpiSelector.select(
                beanFactory, MergeResolver.class, "order", MergeResolver::projectionCode);

        assertThat(selected).isSameAs(exact);
    }

    @Test
    void exactBeanWinsOverGlobalBean() {
        DefaultListableBeanFactory beanFactory = new DefaultListableBeanFactory();
        MergeResolver global = resolver(null);
        MergeResolver exact = resolver("order");
        beanFactory.registerSingleton("globalResolver", global);
        beanFactory.registerSingleton("orderResolver", exact);

        MergeResolver selected = ProjectionSpiSelector.select(
                beanFactory, MergeResolver.class, "order", MergeResolver::projectionCode);

        assertThat(selected).isSameAs(exact);
    }

    @Test
    void globalBeanUsedWhenProjectionHasNoExactMatch() {
        DefaultListableBeanFactory beanFactory = new DefaultListableBeanFactory();
        MergeResolver global = resolver(null);
        MergeResolver other = resolver("other");
        beanFactory.registerSingleton("globalResolver", global);
        beanFactory.registerSingleton("otherResolver", other);

        MergeResolver selected = ProjectionSpiSelector.select(
                beanFactory, MergeResolver.class, "order", MergeResolver::projectionCode);

        assertThat(selected).isSameAs(global);
    }

    @Test
    void throwsWhenTwoExactBeansTargetSameProjection() {
        DefaultListableBeanFactory beanFactory = new DefaultListableBeanFactory();
        beanFactory.registerSingleton("firstResolver", resolver("order"));
        beanFactory.registerSingleton("secondResolver", resolver("order"));

        assertThatThrownBy(() -> ProjectionSpiSelector.select(
                beanFactory, MergeResolver.class, "order", MergeResolver::projectionCode))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("MergeResolver")
                .hasMessageContaining("order");
    }

    @Test
    void throwsWhenTwoGlobalBeansRegistered() {
        DefaultListableBeanFactory beanFactory = new DefaultListableBeanFactory();
        beanFactory.registerSingleton("firstResolver", resolver(null));
        beanFactory.registerSingleton("secondResolver", resolver(null));

        assertThatThrownBy(() -> ProjectionSpiSelector.select(
                beanFactory, MergeResolver.class, "order", MergeResolver::projectionCode))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("MergeResolver")
                .hasMessageContaining("order");
    }

    @Test
    void nullProjectionCodeFromCallerMatchesOnlyGlobalBeans() {
        DefaultListableBeanFactory beanFactory = new DefaultListableBeanFactory();
        MergeResolver global = resolver(null);
        MergeResolver exact = resolver("order");
        beanFactory.registerSingleton("globalResolver", global);
        beanFactory.registerSingleton("orderResolver", exact);

        MergeResolver selected = ProjectionSpiSelector.select(
                beanFactory, MergeResolver.class, null, MergeResolver::projectionCode);

        assertThat(selected).isSameAs(global);
    }

    private MergeResolver resolver(String projectionCode) {
        return new MergeResolver() {
            @Override
            public Object resolveConflict(String projectionCode,
                                          String targetColumn,
                                          Object primaryValue,
                                          Object overlayValue,
                                          SourceBinding baseBinding,
                                          SourceBinding overlayBinding,
                                          TargetNode target) {
                return overlayValue;
            }

            @Override
            public String projectionCode() {
                return projectionCode;
            }
        };
    }
}
