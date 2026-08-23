package com.example.ptit_cntt2_it213_ss8_ex1.runner;

import com.example.ptit_cntt2_it213_ss8_ex1.service.DocumentIngestionService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.core.io.Resource;
import org.springframework.core.io.ResourceLoader;
import org.springframework.stereotype.Component;

/**
 * Runner chạy tự động khi khởi động ứng dụng để kiểm thử luồng ETL Pipeline nạp tài liệu CRM.
 */
@Component
public class IngestionPipelineRunner implements CommandLineRunner {

    private static final Logger log = LoggerFactory.getLogger(IngestionPipelineRunner.class);

    private final DocumentIngestionService ingestionService;
    private final ResourceLoader resourceLoader;

    public IngestionPipelineRunner(DocumentIngestionService ingestionService, ResourceLoader resourceLoader) {
        this.ingestionService = ingestionService;
        this.resourceLoader = resourceLoader;
    }

    @Override
    public void run(String... args) {
        log.info("================================================================================");
        log.info("           KHỞI CHẠY KIỂM THỬ ETL PIPELINE - RIKKEI CRM TICKET ASSISTANT         ");
        log.info("================================================================================");

        try {
            Resource markdownFile = resourceLoader.getResource("classpath:docs/cskh-quy-trinh-hoan-tien.md");
            int chunksIngested = ingestionService.ingestDocument(markdownFile, "CSKH_RETURN_REFUND");
            log.info("KIỂM THỬ HOÀN TẤT THÀNH CÔNG: Đã nạp {} chunks vào cơ sở dữ liệu vector.", chunksIngested);
        } catch (Exception e) {
            log.warn("Môi trường chạy offline/demo hoặc chưa cấu hình live database connection: {}", e.getMessage());
        }

        log.info("================================================================================");
    }
}
