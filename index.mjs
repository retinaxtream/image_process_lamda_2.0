

import { GetCommandInvocationCommand } from '@aws-sdk/client-ssm';
import { EC2Client, DescribeInstancesCommand, StartInstancesCommand, waitUntilInstanceRunning } from '@aws-sdk/client-ec2';
import { SQSClient, SendMessageCommand } from '@aws-sdk/client-sqs';
import { CloudWatchClient, PutMetricDataCommand } from '@aws-sdk/client-cloudwatch';
import { SSMClient, SendCommandCommand } from '@aws-sdk/client-ssm';


// FIXED Configuration
const CONFIG = {
    INSTANCE_ID: process.env.INSTANCE_ID || 'i-02048d51f2d678a0f',
    QUEUE_URL: process.env.QUEUE_URL || 'https://sqs.ap-south-1.amazonaws.com/992382843794/image-process-queue',
    AWS_REGION: process.env.AWS_REGION || 'ap-south-1',

    // FIXED: Face Search Configuration
    FACE_SEARCH_INSTANCE_ID: process.env.FACE_SEARCH_INSTANCE_ID || 'i-04517ce86e2c3a9ed',
    ENABLE_FACE_SEARCH: process.env.ENABLE_FACE_SEARCH !== 'false',
    FACE_SEARCH_API_PORT: process.env.FACE_SEARCH_API_PORT || '5000',
    
    // FIXED: More aggressive timeout and retry settings
    FACE_SEARCH_TIMEOUT: parseInt(process.env.FACE_SEARCH_TIMEOUT || '180'), // 3 minutes
    FACE_SEARCH_MAX_RETRIES: parseInt(process.env.FACE_SEARCH_MAX_RETRIES || '5'),
    FACE_SEARCH_RETRY_DELAY: parseInt(process.env.FACE_SEARCH_RETRY_DELAY || '15'), // 15 seconds
    FACE_SEARCH_CONSISTENCY_WAIT: parseInt(process.env.FACE_SEARCH_CONSISTENCY_WAIT || '10'), // 10 seconds

    BATCH_CONFIG: {
        'c7g.large': {
            maxBatchSize: 50,
            maxMessages: 10,
            visibilityTimeout: 600,
            imagesPerMinute: 60
        },
        'c7g.xlarge': {
            maxBatchSize: 100,
            maxMessages: 15,
            visibilityTimeout: 900,
            imagesPerMinute: 120
        },
        'c7g.2xlarge': {
            maxBatchSize: 200,
            maxMessages: 20,
            visibilityTimeout: 1200,
            imagesPerMinute: 250
        }
    }
};


// OPTIMIZED Configuration - Add these changes to the top of your Lambda
const OPTIMIZED_CONFIG = {
    ...CONFIG, // Keep existing config
    
    // FASTER timeouts for guest processing
    GUEST_PROCESSING_TIMEOUT: 60, // 1 minute instead of 3
    GUEST_PROCESSING_MAX_RETRIES: 2, // Fewer retries for speed
    GUEST_PROCESSING_RETRY_DELAY: 5, // 5 seconds instead of 15
    
    // Skip face search for guest processing initially
    SKIP_IMMEDIATE_FACE_SEARCH: true,
    
    // Faster EC2 checks
    EC2_QUICK_CHECK: true,
    EC2_SKIP_LONG_WAIT: true,
};

// Initialize AWS clients
const ec2Client = new EC2Client({ region: CONFIG.AWS_REGION });
const cloudwatchClient = new CloudWatchClient({ region: CONFIG.AWS_REGION });
const sqsClient = new SQSClient({ region: CONFIG.AWS_REGION });
const ssmClient = new SSMClient({ region: CONFIG.AWS_REGION });

// ===================================
// FIXED Face Search Integration
// ===================================

async function triggerFaceSearchForEvent(eventId, updateMode = "incremental", processType = null) {
    if (!CONFIG.ENABLE_FACE_SEARCH || !eventId) {
        console.log('⚠️ Face search disabled or no eventId provided');
        return { success: false, reason: 'disabled_or_no_event' };
    }

    try {
        console.log(`🔍 FIXED: Starting face search for event: ${eventId}`);
        console.log(`   Process type: ${processType}`);
        console.log(`   Update mode: ${updateMode}`);
        
        // FIXED: Determine process context
        let finalUpdateMode = updateMode;
        let isPoolExpansion = false;
        
        if (processType === 'pool' || processType === 'normal' || processType === '/imageprocess' || processType === '/imageprocess_v2') {
            finalUpdateMode = 'incremental';
            isPoolExpansion = true;
            console.log('🎯 POOL IMAGE PROCESSING DETECTED - Pool expansion mode');
        } else if (processType === 'guest' || processType === '/guestprocess') {
            finalUpdateMode = 'incremental';
            isPoolExpansion = false;
            console.log('👤 Guest image processing - Regular incremental mode');
        }

        // FIXED: Wait for DynamoDB consistency
        console.log(`⏳ Waiting ${CONFIG.FACE_SEARCH_CONSISTENCY_WAIT}s for DynamoDB consistency...`);
        await new Promise(resolve => setTimeout(resolve, CONFIG.FACE_SEARCH_CONSISTENCY_WAIT * 1000));

        // Ensure face search instance is running
        const faceSearchInstance = await ensureFaceSearchInstanceRunning();
        if (!faceSearchInstance) {
            throw new Error('Face search instance not available');
        }

        // FIXED: Call face search API with comprehensive context
        const searchResult = await callFaceSearchAPIWithRetries(eventId, finalUpdateMode, {
            process_type: processType,
            is_pool_expansion: isPoolExpansion,
            source: 'lambda_trigger',
            timestamp: new Date().toISOString(),
            original_update_mode: updateMode,
            final_update_mode: finalUpdateMode
        });

        if (searchResult.success) {
            await publishFaceSearchMetrics(eventId, 'success');
            console.log(`✅ FIXED: Face search completed successfully for event ${eventId}`);
            return {
                success: true,
                eventId: eventId,
                updateMode: finalUpdateMode,
                isPoolExpansion: isPoolExpansion,
                result: searchResult,
                timestamp: new Date().toISOString()
            };
        } else {
            throw new Error(`Face search failed: ${searchResult.error}`);
        }

    } catch (error) {
        console.error(`❌ FIXED: Face search failed for event ${eventId}:`, error);
        await publishFaceSearchMetrics(eventId, 'error', error.message);
        
        return {
            success: false,
            eventId: eventId,
            error: error.message,
            timestamp: new Date().toISOString()
        };
    }
}

async function ensureFaceSearchInstanceRunning() {
    console.log(`🔍 FIXED: Checking face search instance: ${CONFIG.FACE_SEARCH_INSTANCE_ID}`);

    try {
        const describeCommand = new DescribeInstancesCommand({
            InstanceIds: [CONFIG.FACE_SEARCH_INSTANCE_ID]
        });

        const response = await ec2Client.send(describeCommand);

        if (!response.Reservations || response.Reservations.length === 0) {
            throw new Error(`Face search instance ${CONFIG.FACE_SEARCH_INSTANCE_ID} not found`);
        }

        const instance = response.Reservations[0].Instances[0];
        const state = instance.State.Name;

        console.log(`📊 Face search instance state: ${state}`);

        switch (state) {
            case 'running':
                console.log('✅ Face search instance is running');
                return {
                    instanceId: CONFIG.FACE_SEARCH_INSTANCE_ID,
                    state: 'running'
                };

            case 'stopped':
                console.log('🚀 Starting face search instance...');
                const startCommand = new StartInstancesCommand({
                    InstanceIds: [CONFIG.FACE_SEARCH_INSTANCE_ID]
                });
                await ec2Client.send(startCommand);

                console.log('⏳ Waiting for face search instance to start...');
                await waitUntilInstanceRunning(
                    {
                        client: ec2Client,
                        maxWaitTime: 300
                    },
                    {
                        InstanceIds: [CONFIG.FACE_SEARCH_INSTANCE_ID]
                    }
                );

                // FIXED: Additional wait for service to be ready
                console.log('⏳ Waiting for face search service to initialize...');
                await new Promise(resolve => setTimeout(resolve, 90000)); // 90 seconds

                return {
                    instanceId: CONFIG.FACE_SEARCH_INSTANCE_ID,
                    state: 'running'
                };

            case 'pending':
                console.log('⏳ Face search instance is starting, waiting...');
                await waitUntilInstanceRunning(
                    {
                        client: ec2Client,
                        maxWaitTime: 300
                    },
                    {
                        InstanceIds: [CONFIG.FACE_SEARCH_INSTANCE_ID]
                    }
                );

                return {
                    instanceId: CONFIG.FACE_SEARCH_INSTANCE_ID,
                    state: 'running'
                };

            default:
                console.error(`❌ Face search instance in unexpected state: ${state}`);
                return null;
        }

    } catch (error) {
        console.error('💥 Failed to manage face search instance:', error);
        return null;
    }
}

async function callFaceSearchAPIWithRetries(eventId, updateMode = "incremental", triggerContext = null) {
    const maxRetries = CONFIG.FACE_SEARCH_MAX_RETRIES;
    let lastError;

    for (let attempt = 1; attempt <= maxRetries; attempt++) {
        try {
            console.log(`📞 FIXED: Face search API call attempt ${attempt}/${maxRetries} for event ${eventId}`);

            const result = await callFaceSearchAPI(eventId, updateMode, triggerContext, attempt);
            
            if (result.success) {
                console.log(`✅ FIXED: Face search API call successful on attempt ${attempt}`);
                return result;
            } else {
                lastError = new Error(result.error || 'Unknown API error');
                console.log(`⚠️ Face search API call failed on attempt ${attempt}: ${lastError.message}`);
            }

        } catch (error) {
            lastError = error;
            console.log(`❌ Face search API call error on attempt ${attempt}: ${error.message}`);
        }

        // Wait before retry (except on last attempt)
        if (attempt < maxRetries) {
            const delay = CONFIG.FACE_SEARCH_RETRY_DELAY * 1000;
            console.log(`⏳ Waiting ${CONFIG.FACE_SEARCH_RETRY_DELAY} seconds before retry...`);
            await new Promise(resolve => setTimeout(resolve, delay));
        }
    }

    console.error(`💥 All ${maxRetries} face search API attempts failed`);
    return {
        success: false,
        error: lastError?.message || 'All retry attempts failed'
    };
}

async function callFaceSearchAPI(eventId, updateMode = "incremental", triggerContext = null, attempt = 1) {
    try {
        console.log(`🌐 FIXED: Calling face search API for event ${eventId} (attempt ${attempt})`);

        // FIXED: Enhanced payload with all context
        const payload = {
            eventId: eventId,
            updateMode: updateMode,
            trigger_context: triggerContext || {
                process_type: 'unknown',
                is_pool_expansion: false,
                source: 'lambda_fallback',
                timestamp: new Date().toISOString()
            }
        };

        // FIXED: More robust API command
        const apiCommand = [
            `curl -X POST http://localhost:${CONFIG.FACE_SEARCH_API_PORT}/search/process`,
            `-H "Content-Type: application/json"`,
            `-H "User-Agent: Lambda-FaceSearch-Fixed/${attempt}"`,
            `-H "Accept: application/json"`,
            `-d '${JSON.stringify(payload)}'`,
            `--connect-timeout 30`,
            `--max-time ${CONFIG.FACE_SEARCH_TIMEOUT}`,
            `--retry 2`,
            `--retry-delay 10`,
            `--retry-connrefused`,
            `--retry-all-errors`,
            `--show-error`,
            `--fail`,
            `-w "\\nHTTP_STATUS:%{http_code}\\nTIME_TOTAL:%{time_total}\\n"`
        ].join(' ');

        console.log(`🔧 FIXED SSM Command: ${apiCommand}`);
        console.log(`📋 Payload: ${JSON.stringify(payload, null, 2)}`);

        // FIXED: Enhanced SSM command execution
        const command = new SendCommandCommand({
            InstanceIds: [CONFIG.FACE_SEARCH_INSTANCE_ID],
            DocumentName: 'AWS-RunShellScript',
            Parameters: {
                commands: [
                    '#!/bin/bash',
                    'set -e',
                    'echo "=== FIXED FACE SEARCH API CALL ==="',
                    `echo "Event ID: ${eventId}"`,
                    `echo "Update Mode: ${updateMode}"`,
                    `echo "Attempt: ${attempt}"`,
                    'echo "Starting face search API call..."',
                    '',
                    '# Check if service is running',
                    `if ! curl -s http://localhost:${CONFIG.FACE_SEARCH_API_PORT}/ >/dev/null 2>&1; then`,
                    '  echo "ERROR: Face search service not responding"',
                    '  exit 1',
                    'fi',
                    '',
                    '# Make API call',
                    `RESULT=$(${apiCommand} 2>&1)`,
                    'EXIT_CODE=$?',
                    '',
                    'echo "=== API RESPONSE ==="',
                    'echo "$RESULT"',
                    'echo "=== END RESPONSE ==="',
                    '',
                    '# Extract HTTP status',
                    'HTTP_STATUS=$(echo "$RESULT" | grep -o "HTTP_STATUS:[0-9]*" | cut -d: -f2)',
                    'TIME_TOTAL=$(echo "$RESULT" | grep -o "TIME_TOTAL:[0-9.]*" | cut -d: -f2)',
                    '',
                    'echo "Exit Code: $EXIT_CODE"',
                    'echo "HTTP Status: $HTTP_STATUS"',
                    'echo "Time Total: $TIME_TOTAL"',
                    '',
                    '# Check for success',
                    'if [ "$EXIT_CODE" = "0" ] && [ "$HTTP_STATUS" = "200" ]; then',
                    '  echo "SUCCESS: Face search API call completed"',
                    '  exit 0',
                    'elif [ "$HTTP_STATUS" = "202" ]; then',
                    '  echo "ACCEPTED: Face search API call accepted"',
                    '  exit 0',
                    'else',
                    '  echo "FAILED: Face search API call failed"',
                    '  echo "Exit code: $EXIT_CODE, HTTP status: $HTTP_STATUS"',
                    '  exit 1',
                    'fi'
                ],
                executionTimeout: [String(CONFIG.FACE_SEARCH_TIMEOUT + 60)]
            },
            Comment: `FIXED Face search for event ${eventId} (attempt ${attempt})`,
            TimeoutSeconds: CONFIG.FACE_SEARCH_TIMEOUT + 120
        });

        const sendResult = await ssmClient.send(command);
        const commandId = sendResult.Command.CommandId;
        
        console.log('✅ FIXED: SSM command sent successfully');
        console.log(`📧 SSM Command ID: ${commandId}`);
        
        // FIXED: Enhanced command monitoring
        console.log('⏳ FIXED: Waiting for face search to complete...');
        
        const maxWaitTime = CONFIG.FACE_SEARCH_TIMEOUT + 120;
        const pollInterval = 10000; // 10 seconds
        const maxPolls = Math.floor(maxWaitTime * 1000 / pollInterval);
        
        for (let i = 0; i < maxPolls; i++) {
            try {
                const getStatusCommand = new GetCommandInvocationCommand({
                    CommandId: commandId,
                    InstanceId: CONFIG.FACE_SEARCH_INSTANCE_ID
                });
                
                const statusResult = await ssmClient.send(getStatusCommand);
                
                console.log(`📊 FIXED: Command status (poll ${i+1}/${maxPolls}): ${statusResult.Status}`);
                
                if (statusResult.Status === 'Success') {
                    console.log('✅ FIXED: Face search completed successfully');
                    console.log('📄 Command output:', statusResult.StandardOutputContent);
                    
                    const output = statusResult.StandardOutputContent || '';
                    
                    // FIXED: Better success detection
                    if (output.includes('HTTP Status: 200') || 
                        output.includes('HTTP Status: 202') || 
                        output.includes('SUCCESS:') ||
                        output.includes('ACCEPTED:')) {
                        return {
                            success: true,
                            message: 'FIXED: Face search completed successfully',
                            commandId: commandId,
                            eventId: eventId,
                            attempt: attempt,
                            output: output
                        };
                    } else {
                        console.warn('⚠️ FIXED: Face search API returned unexpected result');
                        return {
                            success: false,
                            error: 'Face search API returned unexpected result',
                            output: output
                        };
                    }
                } else if (statusResult.Status === 'Failed' || statusResult.Status === 'Cancelled') {
                    console.error(`❌ FIXED: Command failed with status: ${statusResult.Status}`);
                    console.error('📄 Error output:', statusResult.StandardErrorContent);
                    return {
                        success: false,
                        error: `Command failed: ${statusResult.Status}`,
                        errorOutput: statusResult.StandardErrorContent
                    };
                } else if (statusResult.Status === 'InProgress' || statusResult.Status === 'Pending') {
                    // Still running, wait before next poll
                    await new Promise(resolve => setTimeout(resolve, pollInterval));
                } else {
                    console.warn(`⚠️ FIXED: Unexpected command status: ${statusResult.Status}`);
                    await new Promise(resolve => setTimeout(resolve, pollInterval));
                }
                
            } catch (pollError) {
                if (pollError.name === 'InvocationDoesNotExist') {
                    console.log('⏳ FIXED: Command not yet available, waiting...');
                    await new Promise(resolve => setTimeout(resolve, pollInterval));
                } else {
                    console.error('❌ FIXED: Error polling command status:', pollError);
                    await new Promise(resolve => setTimeout(resolve, pollInterval));
                }
            }
        }
        
        // Timeout reached
        console.error('⏰ FIXED: Timeout waiting for face search to complete');
        return {
            success: false,
            error: 'Timeout waiting for face search completion',
            commandId: commandId
        };

    } catch (error) {
        console.error(`💥 FIXED: SSM face search API call failed:`, error);
        
        if (error.name === 'InvalidInstanceId') {
            console.error(`❌ Invalid instance ID: ${CONFIG.FACE_SEARCH_INSTANCE_ID}`);
        } else if (error.name === 'AccessDenied') {
            console.error(`❌ SSM access denied. Check IAM permissions`);
        } else if (error.name === 'ThrottlingException') {
            console.error(`❌ SSM throttling. Too many concurrent requests`);
        }
        
        return {
            success: false,
            error: error.message,
            errorType: error.name,
            eventId: eventId,
            attempt: attempt
        };
    }
}

async function publishFaceSearchMetrics(eventId, status, errorMessage = null) {
    try {
        const metricData = [
            {
                MetricName: 'FaceSearchTriggers',
                Value: 1,
                Unit: 'Count',
                Dimensions: [
                    { Name: 'EventId', Value: eventId },
                    { Name: 'Status', Value: status }
                ]
            }
        ];

        if (status === 'error' && errorMessage) {
            metricData.push({
                MetricName: 'FaceSearchErrors',
                Value: 1,
                Unit: 'Count',
                Dimensions: [
                    { Name: 'EventId', Value: eventId },
                    { Name: 'ErrorType', Value: errorMessage.substring(0, 50) }
                ]
            });
        }

        const command = new PutMetricDataCommand({
            Namespace: 'ImageProcessing/FaceSearchFixed',
            MetricData: metricData
        });

        await cloudwatchClient.send(command);
        console.log('📊 FIXED: Face search metrics published');

    } catch (error) {
        console.error('📊 Failed to publish face search metrics:', error);
    }
}

// ===================================
// FIXED Lambda Handler
// ===================================

export const handler = async (event, context) => {
    console.log("🚀 FIXED Lambda started - EVENT:", JSON.stringify(event, null, 2));
    const startTime = Date.now();

    try {
        // Handle face search trigger requests
        const path = event.rawPath || event.path || '';
        
        if (path === '/default/search_v2' || path === '/search_v2') {
            console.log('🔍 FIXED: Processing face search trigger request...');
            return await handleFaceSearchTrigger(event, context);
        }

        // Check for face search action in body
        if (event.body) {
            try {
                const bodyData = JSON.parse(event.body);
                if (bodyData.action === 'trigger_search' || bodyData.action === 'health_check') {
                    console.log('🔍 FIXED: Processing face search trigger request (detected by action)...');
                    return await handleFaceSearchTrigger(event, context);
                }
            } catch (e) {
                // Continue with normal processing
            }
        }

        // Parse request for regular image processing
        let data, processType;

        if (event.body) {
            try {
                data = JSON.parse(event.body);
                processType = data.processtype || event.rawPath || event.path || '/imageprocess';
            } catch (parseError) {
                console.error('❌ Failed to parse event body:', parseError);
                return createResponse(400, { error: 'Invalid JSON in request body' });
            }
        } else {
            data = event.data || event;
            processType = data.processtype || event.processtype || '/imageprocess';
        }

        console.log(`📋 FIXED: Process type: ${processType}`);

        // Validate input
        if (!data) {
            return createResponse(400, { error: 'No data provided in request' });
        }

        const eventId = data.eventId || data.data?.eventId || data.event_id;
        if (!eventId) {
            console.error('❌ Missing eventId in data:', JSON.stringify(data, null, 2));
            return createResponse(400, { error: 'Missing required field: eventId' });
        }

        const s3Keys = data.s3key || data.data?.s3key || data.s3_keys;
        if (!s3Keys || !Array.isArray(s3Keys) || s3Keys.length === 0) {
            console.error('❌ Missing or invalid s3key array in data:', JSON.stringify(data, null, 2));
            return createResponse(400, { error: 'Missing or invalid s3key array' });
        }

        console.log(`✅ FIXED: Validated input - Event: ${eventId}, Images: ${s3Keys.length}`);

        // Start or verify EC2 instance
        console.log('🖥️ Managing image processing EC2 instance...');
        const instanceInfo = await manageEC2Instance(CONFIG.INSTANCE_ID);

        if (!instanceInfo) {
            return createResponse(500, { error: 'Failed to start image processing EC2 instance' });
        }

        console.log(`✅ Image processing instance ready: ${instanceInfo.instanceId} (${instanceInfo.instanceType})`);

        // Process based on request type
        let result;
        let batchId = `batch_${Date.now()}_${Math.random().toString(36).substr(2, 9)}`;

        if (processType === '/guestprocess') {
            console.log('👤 FIXED: Processing guest images...');
            result = await processGuestImages(data, processType, instanceInfo);
        } else if (s3Keys && Array.isArray(s3Keys)) {
            console.log('🖼️ FIXED: Processing batch images...');
            result = await processBatchImages({
                eventId: eventId,
                s3key: s3Keys,
                ...data
            }, processType, instanceInfo);
        } else {
            console.log('📄 FIXED: Processing single message...');
            result = await processSingleMessage(data, processType, instanceInfo);
        }

        // FIXED: Enhanced face search triggering
        let faceSearchResult = null;
        if (result && eventId) {
            console.log(`🎯 FIXED: Triggering face search for event ${eventId} after successful processing`);
            console.log(`   Process type: ${processType}`);
            console.log(`   Images processed: ${s3Keys.length}`);
            
            // FIXED: Always wait a bit more for EC2 processing to complete
            console.log('⏳ FIXED: Waiting additional time for EC2 processing to complete...');
            await new Promise(resolve => setTimeout(resolve, 15000)); // 15 seconds
            
            faceSearchResult = await triggerFaceSearchForEvent(eventId, "incremental", processType);
            
            if (faceSearchResult && faceSearchResult.success) {
                console.log('✅ FIXED: Face search trigger completed successfully');
            } else {
                console.warn('⚠️ FIXED: Face search trigger failed, but continuing...');
            }
        }

        const processingTime = Date.now() - startTime;
        console.log(`⏱️ FIXED: Lambda completed in ${processingTime}ms`);

        return createResponse(200, {
            ...result,
            lambdaProcessingTime: processingTime,
            faceSearchEnabled: CONFIG.ENABLE_FACE_SEARCH,
            faceSearchResult: faceSearchResult,
            batchId: batchId,
            fixed: true,
            version: "3.0-fixed"
        });

    } catch (error) {
        console.error('💥 FIXED: Lambda error:', error);
        const processingTime = Date.now() - startTime;

        return createResponse(500, {
            error: 'Processing failed',
            message: error.message,
            processingTime: processingTime,
            stack: process.env.NODE_ENV === 'development' ? error.stack : undefined,
            fixed: true
        });
    }
};

// ===================================
// FIXED Face Search Trigger Handler
// ===================================

async function handleFaceSearchTrigger(event, context) {
    console.log('🔍 FIXED: === FACE SEARCH TRIGGER HANDLER ===');

    try {
        let data;
        if (event.body) {
            data = JSON.parse(event.body);
        } else {
            data = event;
        }

        console.log('📋 FIXED: Face search trigger data:', JSON.stringify(data, null, 2));

        const eventId = data.eventId || data.event_id;
        const action = data.action || 'trigger_search';
        const updateMode = data.updateMode || 'incremental';

        // Handle health check
        if (action === 'health_check') {
            console.log('💓 FIXED: Face search health check received');
            return createResponse(200, {
                status: 'healthy',
                service: 'face-search-lambda-fixed',
                timestamp: new Date().toISOString(),
                fixed: true
            });
        }

        // Validate eventId for search requests
        if (!eventId) {
            console.error('❌ Missing eventId for face search trigger');
            return createResponse(400, {
                error: 'Missing required field: eventId',
                action: action,
                fixed: true
            });
        }

        console.log(`🎯 FIXED: Processing face search trigger for event: ${eventId}`);

        // FIXED: Enhanced trigger context
        const triggerContext = {
            process_type: data.processType || 'manual',
            is_pool_expansion: data.processType !== 'guest',
            source: 'lambda_trigger_direct',
            timestamp: new Date().toISOString(),
            manual_trigger: true
        };

        // Trigger face search
        const faceSearchResult = await triggerFaceSearchForEvent(eventId, updateMode, triggerContext);

        if (faceSearchResult.success) {
            console.log('✅ FIXED: Face search triggered successfully');
            return createResponse(200, {
                status: 'success',
                message: 'FIXED: Face search triggered successfully',
                eventId: eventId,
                faceSearchEnabled: CONFIG.ENABLE_FACE_SEARCH,
                result: faceSearchResult,
                timestamp: new Date().toISOString(),
                fixed: true
            });
        } else {
            console.log('⚠️ FIXED: Face search trigger failed');
            return createResponse(500, {
                status: 'error',
                message: 'FIXED: Face search trigger failed',
                eventId: eventId,
                error: faceSearchResult.error,
                timestamp: new Date().toISOString(),
                fixed: true
            });
        }

    } catch (error) {
        console.error('💥 FIXED: Face search trigger error:', error);
        return createResponse(500, {
            error: 'FIXED: Face search trigger failed',
            message: error.message,
            timestamp: new Date().toISOString(),
            fixed: true
        });
    }
}

// ===================================
// Helper Functions (unchanged but marked as fixed)
// ===================================

async function manageEC2Instance(instanceId) {
    console.log(`🖥️ FIXED: Checking EC2 instance ${instanceId}...`);

    try {
        const describeCommand = new DescribeInstancesCommand({
            InstanceIds: [instanceId]
        });

        const response = await ec2Client.send(describeCommand);

        if (!response.Reservations || response.Reservations.length === 0) {
            console.error(`❌ Instance ${instanceId} not found`);
            return null;
        }

        let instance = response.Reservations[0].Instances[0];
        const state = instance.State.Name;
        const instanceType = instance.InstanceType;

        console.log(`📊 Instance state: ${state}, Type: ${instanceType}`);

        switch (state) {
            case 'running':
                console.log('✅ Instance is already running');
                break;

            case 'stopped':
                console.log('🚀 Starting instance...');
                const startCommand = new StartInstancesCommand({
                    InstanceIds: [instanceId]
                });
                await ec2Client.send(startCommand);

                await waitUntilInstanceRunning(
                    {
                        client: ec2Client,
                        maxWaitTime: 300
                    },
                    {
                        InstanceIds: [instanceId]
                    }
                );

                console.log('✅ Instance started successfully');
                const updatedResponse = await ec2Client.send(describeCommand);
                instance = updatedResponse.Reservations[0].Instances[0];
                break;

            case 'stopping':
                console.log('⏳ Instance is stopping, waiting...');
                await new Promise(resolve => setTimeout(resolve, 15000));
                return manageEC2Instance(instanceId);

            case 'pending':
                console.log('⏳ Instance is starting, waiting...');
                await waitUntilInstanceRunning(
                    {
                        client: ec2Client,
                        maxWaitTime: 300
                    },
                    {
                        InstanceIds: [instanceId]
                    }
                );
                const pendingResponse = await ec2Client.send(describeCommand);
                instance = pendingResponse.Reservations[0].Instances[0];
                break;

            default:
                console.error(`❌ Instance in unexpected state: ${state}`);
                return null;
        }

        const publicIp = instance.PublicIpAddress;
        const privateIp = instance.PrivateIpAddress;
        const ipAddress = publicIp || privateIp;

        return {
            instanceId: instanceId,
            instanceType: instanceType,
            ipAddress: ipAddress,
            state: 'running'
        };

    } catch (error) {
        console.error('💥 EC2 management error:', error);
        throw error;
    }
}

async function processGuestImages(data, processType, instanceInfo) {
    console.log('👤 FIXED: Processing guest images with data:', JSON.stringify(data, null, 2));

    const actualData = data.data || data;
    const { eventId, s3key: s3Keys, guestId, guestInfo } = actualData;

    if (!eventId || !s3Keys || !Array.isArray(s3Keys)) {
        throw new Error(`Invalid guest processing data: eventId=${eventId}, s3Keys=${s3Keys ? s3Keys.length : 'null'}`);
    }

    console.log(`📊 Processing ${s3Keys.length} guest images for event ${eventId}`);

    const finalGuestInfo = guestInfo || {
        guestId: guestId || `guest_${Date.now()}`,
        name: "Unknown Guest",
        email: "unknown@example.com",
        phone: "unknown",
        registrationId: `reg_${guestId || Date.now()}`
    };

    const sqsMessage = {
        processtype: processType,
        data: {
            eventId: eventId,
            s3key: s3Keys,
            guestId: finalGuestInfo.guestId,
            guestInfo: finalGuestInfo
        }
    };

    const command = new SendMessageCommand({
        QueueUrl: CONFIG.QUEUE_URL,
        MessageBody: JSON.stringify(sqsMessage),
        MessageAttributes: {
            'processType': {
                DataType: 'String',
                StringValue: processType
            },
            'eventId': {
                DataType: 'String',
                StringValue: eventId
            },
            'guestId': {
                DataType: 'String',
                StringValue: finalGuestInfo.guestId
            },
            'isGuestProcessing': {
                DataType: 'String',
                StringValue: 'true'
            }
        }
    });

    const sqsResult = await sqsClient.send(command);

    return {
        message: `FIXED: Guest processing queued for ${s3Keys.length} images`,
        instance: {
            id: instanceInfo.instanceId,
            type: instanceInfo.instanceType,
            ip: instanceInfo.ipAddress
        },
        processing: {
            eventId: eventId,
            guestId: finalGuestInfo.guestId,
            totalImages: s3Keys.length,
            sqsMessageId: sqsResult.MessageId,
            processType: processType
        },
        guestInfo: finalGuestInfo
    };
}

async function processBatchImages(data, processType, instanceInfo) {
    const { eventId, s3key: s3Keys, priority = 'normal' } = data;

    console.log(`🖼️ FIXED: Processing ${s3Keys.length} images for event ${eventId}`);

    const batchConfig = CONFIG.BATCH_CONFIG[instanceInfo.instanceType] || CONFIG.BATCH_CONFIG['c7g.large'];
    const strategy = calculateBatchStrategy(s3Keys.length, priority, batchConfig);
    const messages = createSQSMessages(eventId, s3Keys, processType, strategy);
    const sendResults = await sendMessagesToSQS(messages, priority, eventId);

    return {
        message: `FIXED: Batch processing queued for ${s3Keys.length} images`,
        instance: {
            id: instanceInfo.instanceId,
            type: instanceInfo.instanceType,
            ip: instanceInfo.ipAddress
        },
        processing: {
            eventId: eventId,
            totalImages: s3Keys.length,
            batches: messages.length,
            batchSize: strategy.batchSize,
            sqsMessages: {
                successful: sendResults.successful,
                failed: sendResults.failed,
                ids: sendResults.messageIds
            }
        }
    };
}

async function processSingleMessage(data, processType, instanceInfo) {
    console.log(`📄 FIXED: Processing single message for ${processType}`);

    const message = {
        processtype: processType,
        data: data
    };

    const command = new SendMessageCommand({
        QueueUrl: CONFIG.QUEUE_URL,
        MessageBody: JSON.stringify(message),
        MessageAttributes: {
            'processType': {
                DataType: 'String',
                StringValue: processType
            }
        }
    });

    const result = await sqsClient.send(command);

    return {
        message: 'FIXED: Task added to queue and EC2 ensured running',
        instance_ip: instanceInfo.ipAddress,
        sqs_message_id: result.MessageId
    };
}

function calculateBatchStrategy(imageCount, priority, batchConfig) {
    let batchSize = batchConfig.maxBatchSize;

    if (priority === 'high') {
        batchSize = Math.min(Math.floor(batchSize * 0.6), batchSize);
    } else if (priority === 'low') {
        batchSize = Math.min(Math.floor(batchSize * 1.5), 300);
    }

    const numBatches = Math.ceil(imageCount / batchSize);

    return {
        batchSize: batchSize,
        numBatches: Math.min(numBatches, batchConfig.maxMessages),
        totalImages: imageCount
    };
}

function createSQSMessages(eventId, s3Keys, processType, strategy) {
    const messages = [];
    const { batchSize, numBatches } = strategy;

    for (let i = 0; i < numBatches; i++) {
        const start = i * batchSize;
        const end = Math.min(start + batchSize, s3Keys.length);
        const batch = s3Keys.slice(start, end);

        if (batch.length > 0) {
            messages.push({
                processtype: processType,
                data: {
                    eventId: eventId,
                    s3key: batch,
                    batchIndex: i,
                    totalBatches: numBatches,
                    batchSize: batch.length,
                    timestamp: new Date().toISOString()
                }
            });
        }
    }

    return messages;
}

async function sendMessagesToSQS(messages, priority, eventId) {
    const results = {
        successful: 0,
        failed: 0,
        messageIds: []
    };

    const sendPromises = messages.map(async (message, index) => {
        const command = new SendMessageCommand({
            QueueUrl: CONFIG.QUEUE_URL,
            MessageBody: JSON.stringify(message),
            MessageAttributes: {
                'eventId': {
                    DataType: 'String',
                    StringValue: eventId
                },
                'priority': {
                    DataType: 'String',
                    StringValue: priority
                },
                'batchIndex': {
                    DataType: 'Number',
                    StringValue: index.toString()
                },
                'totalBatches': {
                    DataType: 'Number',
                    StringValue: messages.length.toString()
                }
            },
            DelaySeconds: index > 0 ? Math.min(index * 3, 300) : 0
        });

        try {
            const result = await sqsClient.send(command);
            results.successful++;
            results.messageIds.push(result.MessageId);
            console.log(`✅ Message ${index + 1}/${messages.length} sent: ${result.MessageId}`);
            return { success: true, messageId: result.MessageId };
        } catch (error) {
            console.error(`❌ Failed to send message ${index}:`, error.message);
            results.failed++;
            return { success: false, error: error.message };
        }
    });

    await Promise.all(sendPromises);
    return results;
}

function createResponse(statusCode, body) {
    return {
        statusCode: statusCode,
        headers: {
            'Content-Type': 'application/json',
            'Access-Control-Allow-Origin': '*'
        },
        body: JSON.stringify(body)
    };
}




// OPTIMIZED: Fast guest processing function
async function processGuestImagesOptimized(data, processType, instanceInfo) {
    console.log('⚡ OPTIMIZED: Fast guest processing started');
    
    const actualData = data.data || data;
    const { eventId, s3key: s3Keys, guestId, guestInfo } = actualData;

    if (!eventId || !s3Keys || !Array.isArray(s3Keys)) {
        throw new Error(`Invalid guest processing data: eventId=${eventId}, s3Keys=${s3Keys ? s3Keys.length : 'null'}`);
    }

    console.log(`⚡ Processing ${s3Keys.length} guest images for event ${eventId} (OPTIMIZED)`);

    const finalGuestInfo = guestInfo || {
        guestId: guestId || `guest_${Date.now()}`,
        name: "Unknown Guest", 
        email: "unknown@example.com",
        phone: "unknown",
        registrationId: `reg_${guestId || Date.now()}`
    };

    // OPTIMIZED: Immediate SQS dispatch with priority
    const sqsMessage = {
        processtype: processType,
        priority: 'guest_high', // High priority for guest processing
        data: {
            eventId: eventId,
            s3key: s3Keys,
            guestId: finalGuestInfo.guestId,
            guestInfo: finalGuestInfo,
            optimized: true,
            skipFaceSearch: OPTIMIZED_CONFIG.SKIP_IMMEDIATE_FACE_SEARCH
        }
    };

    const command = new SendMessageCommand({
        QueueUrl: CONFIG.QUEUE_URL,
        MessageBody: JSON.stringify(sqsMessage),
        MessageAttributes: {
            'processType': {
                DataType: 'String',
                StringValue: processType
            },
            'eventId': {
                DataType: 'String',
                StringValue: eventId
            },
            'guestId': {
                DataType: 'String',
                StringValue: finalGuestInfo.guestId
            },
            'priority': {
                DataType: 'String',
                StringValue: 'guest_high'
            },
            'optimized': {
                DataType: 'String',
                StringValue: 'true'
            }
        },
        DelaySeconds: 0 // No delay for guest processing
    });

    const sqsResult = await sqsClient.send(command);
    
    // OPTIMIZED: Schedule face search for later (async)
    if (!OPTIMIZED_CONFIG.SKIP_IMMEDIATE_FACE_SEARCH) {
        scheduleFaceSearchLater(eventId, 'incremental', processType, 30); // 30 seconds delay
    }

    console.log('⚡ OPTIMIZED: Guest processing queued immediately');

    return {
        message: `OPTIMIZED: Guest processing queued for ${s3Keys.length} images`,
        instance: {
            id: instanceInfo.instanceId,
            type: instanceInfo.instanceType,
            ip: instanceInfo.ipAddress
        },
        processing: {
            eventId: eventId,
            guestId: finalGuestInfo.guestId,
            totalImages: s3Keys.length,
            sqsMessageId: sqsResult.MessageId,
            processType: processType,
            optimized: true,
            priority: 'guest_high'
        },
        guestInfo: finalGuestInfo
    };
}

// NEW: Schedule face search for later execution
function scheduleFaceSearchLater(eventId, updateMode, processType, delaySeconds = 30) {
    console.log(`⏰ Scheduling face search for event ${eventId} in ${delaySeconds} seconds`);
    
    setTimeout(async () => {
        try {
            console.log(`🔍 Executing scheduled face search for event ${eventId}`);
            await triggerFaceSearchForEvent(eventId, updateMode, processType);
        } catch (error) {
            console.error(`❌ Scheduled face search failed for event ${eventId}:`, error);
        }
    }, delaySeconds * 1000);
}

// OPTIMIZED: Fast EC2 management
async function manageEC2InstanceOptimized(instanceId) {
    console.log(`⚡ OPTIMIZED: Quick EC2 check for ${instanceId}...`);

    try {
        const describeCommand = new DescribeInstancesCommand({
            InstanceIds: [instanceId]
        });

        const response = await ec2Client.send(describeCommand);

        if (!response.Reservations || response.Reservations.length === 0) {
            console.error(`❌ Instance ${instanceId} not found`);
            return null;
        }

        let instance = response.Reservations[0].Instances[0];
        const state = instance.State.Name;
        const instanceType = instance.InstanceType;

        console.log(`📊 Instance state: ${state}, Type: ${instanceType}`);

        if (state === 'running') {
            console.log('✅ Instance is running - proceeding immediately');
            const publicIp = instance.PublicIpAddress;
            const privateIp = instance.PrivateIpAddress;
            const ipAddress = publicIp || privateIp;

            return {
                instanceId: instanceId,
                instanceType: instanceType,
                ipAddress: ipAddress,
                state: 'running'
            };
        }

        // For non-running instances, start them but don't wait
        if (state === 'stopped') {
            console.log('🚀 Starting instance (async)...');
            const startCommand = new StartInstancesCommand({
                InstanceIds: [instanceId]
            });
            
            // Fire and forget - don't wait for startup
            ec2Client.send(startCommand).catch(error => {
                console.error('❌ Failed to start instance:', error);
            });

            // Return optimistic response
            return {
                instanceId: instanceId,
                instanceType: instanceType,
                ipAddress: 'pending',
                state: 'starting'
            };
        }

        // For pending instances, return optimistic response
        if (state === 'pending') {
            console.log('⏳ Instance starting - proceeding optimistically');
            return {
                instanceId: instanceId,
                instanceType: instanceType,
                ipAddress: 'pending',
                state: 'starting'
            };
        }

        console.warn(`⚠️ Instance in unexpected state: ${state} - proceeding anyway`);
        return {
            instanceId: instanceId,
            instanceType: instanceType,
            ipAddress: 'unknown',
            state: state
        };

    } catch (error) {
        console.error('💥 EC2 check error (proceeding anyway):', error);
        // Return fallback instance info to avoid blocking
        return {
            instanceId: instanceId,
            instanceType: 'unknown',
            ipAddress: 'fallback',
            state: 'unknown'
        };
    }
}

// OPTIMIZED: Updated main handler
export const handlerOptimized = async (event, context) => {
    console.log("⚡ OPTIMIZED Lambda started");
    const startTime = Date.now();

    try {
        // Quick validation
        let data, processType;

        if (event.body) {
            try {
                data = JSON.parse(event.body);
                processType = data.processtype || event.rawPath || event.path || '/imageprocess';
            } catch (parseError) {
                return createResponse(400, { error: 'Invalid JSON in request body' });
            }
        } else {
            data = event.data || event;
            processType = data.processtype || event.processtype || '/imageprocess';
        }

        const eventId = data.eventId || data.data?.eventId || data.event_id;
        if (!eventId) {
            return createResponse(400, { error: 'Missing required field: eventId' });
        }

        // OPTIMIZED: Use fast EC2 management for guest processing
        let instanceInfo;
        if (processType === '/guestprocess') {
            instanceInfo = await manageEC2InstanceOptimized(CONFIG.INSTANCE_ID);
        } else {
            instanceInfo = await manageEC2Instance(CONFIG.INSTANCE_ID);
        }

        if (!instanceInfo) {
            return createResponse(500, { error: 'Failed to manage EC2 instance' });
        }

        // Process based on type
        let result;
        
        if (processType === '/guestprocess') {
            console.log('⚡ OPTIMIZED: Fast guest processing...');
            result = await processGuestImagesOptimized(data, processType, instanceInfo);
        } else {
            // Use existing processing for non-guest requests
            const s3Keys = data.s3key || data.data?.s3key || data.s3_keys;
            if (s3Keys && Array.isArray(s3Keys)) {
                result = await processBatchImages({
                    eventId: eventId,
                    s3key: s3Keys,
                    ...data
                }, processType, instanceInfo);
            } else {
                result = await processSingleMessage(data, processType, instanceInfo);
            }
        }

        const processingTime = Date.now() - startTime;
        console.log(`⚡ OPTIMIZED Lambda completed in ${processingTime}ms`);

        return createResponse(200, {
            ...result,
            lambdaProcessingTime: processingTime,
            optimized: true,
            version: "3.0-optimized"
        });

    } catch (error) {
        console.error('💥 OPTIMIZED Lambda error:', error);
        const processingTime = Date.now() - startTime;

        return createResponse(500, {
            error: 'Processing failed',
            message: error.message,
            processingTime: processingTime,
            optimized: true
        });
    }
};

// ===================================
// FIXED Environment Validation
// ===================================

console.log('🔧 FIXED Lambda Configuration:');
console.log(`  Instance ID: ${CONFIG.INSTANCE_ID}`);
console.log(`  Queue URL: ${CONFIG.QUEUE_URL ? 'Set' : 'Missing'}`);
console.log(`  Face Search Instance: ${CONFIG.FACE_SEARCH_INSTANCE_ID}`);
console.log(`  Face Search Enabled: ${CONFIG.ENABLE_FACE_SEARCH}`);
console.log(`  Face Search Timeout: ${CONFIG.FACE_SEARCH_TIMEOUT}s`);
console.log(`  Face Search Max Retries: ${CONFIG.FACE_SEARCH_MAX_RETRIES}`);
console.log(`  Face Search Consistency Wait: ${CONFIG.FACE_SEARCH_CONSISTENCY_WAIT}s`);

if (!CONFIG.INSTANCE_ID || !CONFIG.QUEUE_URL) {
    console.warn('⚠️ Missing required environment variables:');
    if (!CONFIG.INSTANCE_ID) console.warn('  INSTANCE_ID is not defined');
    if (!CONFIG.QUEUE_URL) console.warn('  QUEUE_URL is not defined');
}

if (CONFIG.ENABLE_FACE_SEARCH && !CONFIG.FACE_SEARCH_INSTANCE_ID) {
    console.warn('⚠️ Face search is enabled but FACE_SEARCH_INSTANCE_ID is not defined');
}