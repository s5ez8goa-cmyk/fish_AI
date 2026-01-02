const express = require('express');
const axios = require('axios');

const app = express();
const PORT = 3000;

// 1. 解决CORS：允许你的网页访问此代理
app.use((req, res, next) => {
    res.header('Access-Control-Allow-Origin', '*');
    res.header('Access-Control-Allow-Headers', 'Content-Type');
    next();
});
app.use(express.json());

// 2. 配置你的密钥 (!!! 请替换下面这行 !!!)
const COZE_API_TOKEN = 'eyJhbGciOiJSUzI1NiIsImtpZCI6ImI5ZjQ3NjdlLWUzNmItNGZiZS05ZGI0LWQzMjdiNDRmNzFjNCJ9.eyJpc3MiOiJodHRwczovL2FwaS5jb3plLmNuIiwiYXVkIjpbIkNiTjcyeks2ZjFKTGU1UkVCSkJjVDlLT1Y1UWRQSUw0Il0sImV4cCI6ODIxMDI2Njg3Njc5OSwiaWF0IjoxNzY3MzY4NTg5LCJzdWIiOiJzcGlmZmU6Ly9hcGkuY296ZS5jbi93b3JrbG9hZF9pZGVudGl0eS9pZDo3NTkwNjgzMDA2MzQwMTY5NzM3Iiwic3JjIjoiaW5ib3VuZF9hdXRoX2FjY2Vzc190b2tlbl9pZDo3NTkwNzkwMjkwMDM4ODQ5NTQ1In0.OCjrhOwXDscS2_dzlqgRc6kMZnrPcgvnOB6jnsYJd87OggJDYHXN9ewlBcQI-qbQd2VrRgEHRAIbDsxY4oYDGi1OnSs81unIYMswYCSTE26of5LOiD3wTTpKrlm4yBNalTOYlyabPBpNCNztwVBpnzG_oU3wh7BiUzdE35c-eGImfWewXkglO0EAxnmoxZNfacdkTvazsq35D555X0eb3LLYXyJGy4bm-5UEKl12qCYFSpRSz0-Zz9deMNvqjUoBshr8tRXkoN5cAvYxqWdsx4lc6Tl5OsPxV3Ci07IbBm6yJc70hLWCv70VSwAoSOn4x4z8-Vl0G1Td9OMKcGLfeQ'; // 务必替换为有效令牌
const COZE_PROJECT_ID = '7590667883051499558';

// 3. 定义代理接口（处理流式SSE响应，并带有详细调试日志）
app.post('/api/chat', async (req, res) => {
    console.log('\n====== 收到新请求 ======');
    console.log('用户消息:', req.body.message);
    const userMessage = req.body.message;

    if (!userMessage) {
        return res.status(400).json({ success: false, error: '消息内容不能为空' });
    }

    try {
        // 构造请求体（此变量名在函数内是唯一的）
        const requestBodyForCoze = {
            content: {
                query: {
                    prompt: [
                        {
                            type: 'text',
                            content: { text: userMessage }
                        }
                    ]
                }
            },
            type: 'query',
            project_id: COZE_PROJECT_ID
        };

        console.log('正在请求扣子流式API...');
        // 关键：调用扣子API，并请求原始数据流
        const cozeResponse = await axios.post(
            'https://nr7rggmqrg.coze.site/stream_run',
            requestBodyForCoze,
            {
                headers: {
                    'Authorization': `Bearer ${COZE_API_TOKEN}`,
                    'Content-Type': 'application/json'
                },
                responseType: 'stream' // 这是处理SSE流的关键
            }
        );

        let fullText = ''; // 用于拼接AI的完整回复
        let chunkCount = 0;
        let answerEventCount = 0;

        // 监听数据流，解析SSE格式 (data: {...})
        cozeResponse.data.on('data', chunk => {
            chunkCount++;
            const chunkStr = chunk.toString();
            console.log(`\n--- 收到原始数据块 #${chunkCount} (长度: ${chunkStr.length}) ---`);

            const lines = chunkStr.split('\n');
            for (const line of lines) {
                // 只处理以 ‘data: ‘ 开头的行
                if (line.startsWith('data: ')) {
                    const dataStr = line.substring(6); // 去掉 ‘data: ‘ 前缀
                    
                    // 忽略可能的心跳包（空数据行）
                    if (dataStr.trim() === '') {
                        continue;
                    }

                    try {
                        const eventData = JSON.parse(dataStr);
                        // 打印完整事件对象，查看所有字段
                        console.log(`📦 完整事件数据:`, JSON.stringify(eventData, null, 2));

                        // 尝试从多个可能字段提取文本
                        let potentialText = null;
                        if (eventData.content?.answer) {
                            potentialText = eventData.content.answer;
                        } else if (eventData.content?.thinking) {
                            potentialText = eventData.content.thinking;
                        } else if (eventData.content?.text) {
                            potentialText = eventData.content.text;
                        }

                        if (potentialText) {
                            answerEventCount++;
                            console.log(`✅ 从字段提取到文本 #${answerEventCount}:`, JSON.stringify(potentialText));
                            fullText += potentialText;
                        }

                    } catch (e) {
                        console.log('⚠️ 解析JSON失败，原始内容:', dataStr);
                    }
                }
            }
        });

        // 等待流结束
        await new Promise((resolve, reject) => {
            cozeResponse.data.on('end', () => {
                console.log('\n=== 数据流接收完毕 ===');
                console.log('总计数据块:', chunkCount);
                console.log('有效answer事件:', answerEventCount);
                console.log('最终拼接的完整回复:', JSON.stringify(fullText) || '(空字符串)');
                resolve();
            });
            cozeResponse.data.on('error', (err) => {
                console.error('数据流错误:', err);
                reject(err);
            });
        });

        // 返回给前端
        const responseToFrontend = { 
            success: true, 
            reply: fullText 
        };
        if (!fullText) {
            console.warn('⚠️ 警告：拼接后的完整回复为空字符串！');
            responseToFrontend.reply = '智能体返回了空回复';
        }
        
        console.log('====== 请求处理完毕 ======\n');
        res.json(responseToFrontend);

    } catch (error) {
        console.error('!!! 代理服务器请求出错 !!!:', {
            message: error.message,
            status: error.response?.status,
            data: error.response?.data
        });
        res.status(500).json({ 
            success: false,
            error: '请求上游API失败',
            details: error.message 
        });
    }
});

// 4. 启动服务器
app.listen(PORT, () => {
    console.log(`✅ 代理服务器正在运行：http://localhost:${PORT}`);
    console.log(`📡 代理接口地址：POST http://localhost:${PORT}/api/chat`);
    console.log(`⚙️  已配置为处理扣子API的流式响应 (SSE) 并开启详细调试日志\n`);
});