package com.example.ptit_cntt2_it213_ss8_ex1.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.ai.document.Document;
import org.springframework.ai.reader.markdown.MarkdownDocumentReader;
import org.springframework.ai.reader.markdown.config.MarkdownDocumentReaderConfig;
import org.springframework.ai.transformer.splitter.TokenTextSplitter;
import org.springframework.ai.vectorstore.VectorStore;
import org.springframework.core.io.Resource;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Service phụ trách ETL Pipeline nạp tài liệu CRM Markdown vào cơ sở dữ liệu Vector (Supabase pgvector).
 * Đảm bảo các tiêu chuẩn về Constructor Injection, Transactional, Logging SLF4J và xử lý ngoại lệ an toàn.
 */
@Service
public class DocumentIngestionService {

    private static final Logger log = LoggerFactory.getLogger(DocumentIngestionService.class);

    private final VectorStore vectorStore;
    private final TokenTextSplitter tokenTextSplitter;

    /**
     * Sử dụng Constructor Injection thay vì @Autowired field injection để đảm bảo tính bất biến (immutability)
     * và dễ dàng viết Unit Test với Mockito.
     */
    public DocumentIngestionService(VectorStore vectorStore) {
        this.vectorStore = vectorStore;
        // Cấu hình TokenTextSplitter theo đúng yêu cầu đề bài:
        // defaultChunkSize = 600 tokens
        // minChunkSizeChars = 120 ký tự
        // minChunkLengthToEmbed = 5 tokens
        // maxNumChunks = 10000
        // keepSeparator = true
        this.tokenTextSplitter = new TokenTextSplitter(600, 120, 5, 10000, true);
    }

    /**
     * Đọc tài liệu Markdown từ Resource, phân đoạn (chunking), gắn metadata động và nạp vào pgvector store.
     *
     * @param documentResource Resource chứa file tài liệu Markdown cần nạp
     * @param category Phân loại nghiệp vụ của tài liệu (ví dụ: "CSKH_POLICY", "RETURN_PROCEDURE")
     * @return Số lượng chunk đã được nạp thành công vào VectorStore
     */
    @Transactional
    public int ingestDocument(Resource documentResource, String category) {
        if (documentResource == null) {
            log.error("Resource tài liệu đầu vào bị null!");
            throw new IllegalArgumentException("Resource tài liệu không được để null");
        }

        String filename;
        try {
            filename = documentResource.getFilename();
            if (filename == null || !documentResource.exists() || !documentResource.isReadable()) {
                log.error("File tài liệu không tồn tại hoặc không thể đọc được: {}", filename);
                throw new FileNotFoundException("Tài liệu không tồn tại hoặc không thể truy cập: " + filename);
            }
        } catch (IOException e) {
            log.error("Lỗi khi kiểm tra tính hợp lệ của resource: {}", e.getMessage(), e);
            throw new RuntimeException("Không thể đọc metadata của file tài liệu", e);
        }

        log.info(">>> BẮT ĐẦU ETL PIPELINE NẠP TÀI LIỆU CRM: [{}] (Category: {})", filename, category);

        try {
            // Bước 1: Trích xuất (Extract) - Đọc tài liệu Markdown bằng MarkdownDocumentReader
            MarkdownDocumentReaderConfig config = MarkdownDocumentReaderConfig.builder()
                    .withHorizontalRuleCreateDocument(true)
                    .withIncludeCodeBlock(true)
                    .withIncludeBlockquote(true)
                    .build();

            MarkdownDocumentReader reader = new MarkdownDocumentReader(documentResource, config);
            List<Document> rawDocuments = reader.get();

            if (rawDocuments.isEmpty()) {
                log.warn("Tài liệu [{}] không có nội dung văn bản hợp lệ sau khi đọc!", filename);
                return 0;
            }

            log.info("Trích xuất thành công {} tài liệu gốc từ file [{}]", rawDocuments.size(), filename);

            // Bước 2: Chuyển đổi (Transform) - Phân tách văn bản (Chunking) bằng TokenTextSplitter
            List<Document> splitDocuments = tokenTextSplitter.apply(rawDocuments);
            log.info("Phân tách hoàn tất: Tạo ra {} chunks từ file [{}]", splitDocuments.size(), filename);

            // Bước 3: Bổ sung Metadata động (category, source_file, timestamp, chunk_id)
            List<Document> enrichedDocuments = new ArrayList<>();
            String timestamp = Instant.now().toString();

            for (int i = 0; i < splitDocuments.size(); i++) {
                Document originalChunk = splitDocuments.get(i);
                Map<String, Object> metadata = originalChunk.getMetadata();

                // Gắn metadata động chuẩn RAG
                metadata.put("category", category);
                metadata.put("source_file", filename);
                metadata.put("chunk_index", i + 1);
                metadata.put("total_chunks", splitDocuments.size());
                metadata.put("ingested_at", timestamp);

                Document enrichedChunk = new Document(originalChunk.getId(), originalChunk.getText(), metadata);
                enrichedDocuments.add(enrichedChunk);

                log.debug("Chunk #{} [ID: {}]: Kích thước = {} ký tự, Metadata: {}", 
                        i + 1, enrichedChunk.getId(), enrichedChunk.getText().length(), metadata);
            }

            // Bước 4: Nạp (Load) - Ghi dữ liệu và Vector Embedding vào Supabase pgvector
            log.info("Đang tính toán vector embedding và nạp {} chunks vào Supabase pgvector...", enrichedDocuments.size());
            vectorStore.accept(enrichedDocuments);

            log.info(">>> ETL PIPELINE THÀNH CÔNG: Đã nạp trọn vẹn {} chunks của [{}] vào pgvector store!", 
                    enrichedDocuments.size(), filename);

            return enrichedDocuments.size();

        } catch (Exception ex) {
            log.error("GẶP SỰ CỐ TRONG QUÁ TRÌNH INGESTION TÀI LIỆU [{}]: {}", filename, ex.getMessage(), ex);
            // Transactional sẽ tự động Rollback nếu có RuntimeException
            throw new RuntimeException("Lỗi xử lý nạp tài liệu vào VectorStore: " + ex.getMessage(), ex);
        }
    }
}
