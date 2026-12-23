package meepio.kaer.storage;

import meepio.kaer.storage.mapper.ReleaseMapper;

import javax.sql.DataSource;
import org.apache.ibatis.session.SqlSessionFactory;
import org.mybatis.spring.SqlSessionFactoryBean;
import org.mybatis.spring.annotation.MapperScan;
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
}
