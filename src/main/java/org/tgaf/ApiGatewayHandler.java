package org.tgaf;

import com.amazonaws.services.lambda.runtime.Context;
import com.amazonaws.services.lambda.runtime.RequestHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.Collectors;

public class ApiGatewayHandler implements RequestHandler<Map<String, Object>, String> {

    Logger log = LoggerFactory.getLogger(ApiGatewayHandler.class);

    private static final String sqsQueueUrl = "https://sqs.us-east-2.amazonaws.com/927588814768/fn-ln-process-status-queue"; // Replace with your SQS queue URL


    private final S3Client s3Client = S3Client.builder().build();
    private final SqsClient sqsClient = SqsClient.builder().build();

    @Override
    public String handleRequest(Map<String, Object> input, Context context) {
        String inputBody = (String) input.get("body");
        context.getLogger().log("Received input: " + inputBody);

        String bucketName = "processed-files-bucket";
        String objectKey = "processed-file-" + System.currentTimeMillis() + ".txt";

        Map<String, String> combinedData = getCombinedData(inputBody);

        // Create the processed file content
        String fileContent = combinedData.entrySet().stream()
                .map(entry -> entry.getKey() + "|" + entry.getValue() + ";")
                .collect(Collectors.joining("\n"));

        PutObjectRequest putObjectRequest = PutObjectRequest.builder()
                .bucket(bucketName)
                .key(objectKey)
                .contentLength((long) fileContent.getBytes(StandardCharsets.UTF_8).length)
                .build();

        s3Client.putObject(putObjectRequest, RequestBody.fromString(fileContent));

        context.getLogger().log("File uploaded to S3: " + objectKey);

        log.info("File uploaded to S3: {}", objectKey);

        // Send a message to SQS
        SendMessageRequest send_msg_request = SendMessageRequest.builder()
                .queueUrl(sqsQueueUrl)
                .messageBody(objectKey)
                .build();
        sqsClient.sendMessage(send_msg_request);
        context.getLogger().log("Message sent to SQS for file: " + objectKey);

        log.info("Message sent to SQS for file: {}", objectKey);
        return "Processing complete!";

    }

    private static Map<String, String> getCombinedData(String inputBody) {
        Map<String, String> combinedData = new HashMap<>();
        String[] lines = inputBody.split(";");

        for (String line : lines) {
            if (line.trim().isEmpty()) continue;

            String[] parts = line.split("\\|");
            String index = parts[0].trim();
            String name = parts[1].trim();

            if (combinedData.containsKey(index)) {
                combinedData.put(index, combinedData.get(index) + " " + name);
            } else {
                combinedData.put(index, name);
            }
        }
        return combinedData;
    }
}
