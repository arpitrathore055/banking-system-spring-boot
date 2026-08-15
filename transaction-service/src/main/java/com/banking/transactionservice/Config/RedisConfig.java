package com.banking.transactionservice.Config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class RedisConfig {

    /*
    @Bean
    public RedisTemplate<String,String> redisTemplate(redisConnectionFactory redisConnectionFactory){

        RedisTemplate<String,String> template=new RedisTemplate<>();
        template.setConnectionFactory(redisConnectionFactory);
        template.afterPropertiesSet();
        return template;

    }*/

}
