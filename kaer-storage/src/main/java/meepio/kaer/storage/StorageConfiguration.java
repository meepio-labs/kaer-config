package meepio.kaer.storage;

import meepio.kaer.storage.mapper.ReleaseMapper;

import javax.sql.DataSource;
import org.apache.ibatis.session.SqlSessionFactory;
import org.mybatis.spring.SqlSessionFactoryBean;
import org.mybatis.spring.annotation.MapperScan;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.sql.init.dependency.DependsOnDatabaseInitialization;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** 按 ReleaseMapper 所在包扫描 MyBatis 接口，为服务端注入数据访问组件。 */
@Configuration(proxyBeanMethods = false)
@MapperScan(basePackageClasses = ReleaseMapper.class)
public class StorageConfiguration {
    /** 将应用数据源交给 MyBatis-Spring，Mapper 调用由 Spring 事务管理。 */
    @Bean
    public SqlSessionFactory sqlSessionFactory(DataSource dataSource) throws Exception {
        SqlSessionFactoryBean factory = new SqlSessionFactoryBean();
        factory.setDatabaseIdProvider(new org.apache.ibatis.mapping.VendorDatabaseIdProvider());
        factory.setDataSource(dataSource);
        return factory.getObject();
    }

    /**
     * 开启版本化数据库迁移时，在数据源初始化完成后执行未应用的脚本。
     * 默认关闭，部署侧通过 kaer.storage.migrate=true 显式启用，避免只读账号或存量人工升级流程被自动建表打断。
     */
    @Bean
    @DependsOnDatabaseInitialization
    public SchemaMigrationRunner schemaMigrationRunner(DataSource dataSource,
            @Value("${kaer.storage.migrate:false}") boolean migrate) {
        SchemaMigrationRunner runner = new SchemaMigrationRunner(dataSource);
        if (migrate) runner.migrate();
        return runner;
    }
}
