//import React, { useEffect, useState } from "react";
//import axios from "axios";
//
//function App() {
//  const [data, setData] = useState(null);
//
//  useEffect(() => {
//    // tokenni localStorage'ga oldindan saqlab qo‘ygan bo‘lishing kerak
//    const token = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJ0b2tlbl90eXBlIjoiYWNjZXNzIiwiZXhwIjoxNzU4MTg3MzY5LCJpYXQiOjE3NTgxMDA5NjksImp0aSI6ImM4ZjljY2UxNTlmOTQyOWQ5NTAwYzJhNTRjNTk1NTE1IiwidXNlcl9pZCI6IjEifQ.omM54slkhL7X6V0b8EkRFmj45-tpvAXc5mPRUnCmyLs";
//
//    axios.get("https://api.usug-dev.xdevs.uz/api/v1/dashboard/gnp/", {
//      headers: {
//        Authorization: `Bearer ${token}`, // tokenni qo‘y
//      },
//      withCredentials: true, // cookie-based auth bo‘lsa kerak bo‘ladi
//    })
//    .then(res => {
//      console.log("API javobi:", res.data);
//      setData(res.data);
//    })
//    .catch(err => {
//      console.error("Xatolik:", err.response?.data || err.message);
//    });
//  }, []);
//
//  return (
//    <div>
//      <h1>Dashboard GNP</h1>
//      <pre>{JSON.stringify(data, null, 2)}</pre>
//    </div>
//  );
//}
//
//export default App;


// App.js
import { useEffect, useState } from "react";

const token = "token";

function App() {
    const [messages, setMessages] = useState([]);

    useEffect(() => {
        const connectStream = async () => {
            const res = await fetch("http://192.168.25.64:8080/stream?topic=gnp-1", {
                headers: {
                    Authorization: "Bearer " + token,
                },
            });

            if (!res.ok) {
                console.error("Auth error:", res.status);
                return;
            }

            const reader = res.body.getReader();
            const decoder = new TextDecoder("utf-8");
            let buffer = "";

            while (true) {
                const { value, done } = await reader.read();
                if (done) break;

                buffer += decoder.decode(value, { stream: true });
                let parts = buffer.split("\n\n");
                buffer = parts.pop();

                parts.forEach((part) => {
                    if (part.startsWith("data:")) {
                        const msg = part.replace(/^data:\s*/, "");
                        setMessages((prev) => {
                            const newMessages = [msg, ...prev];
                            return newMessages.slice(0, 50); // faqat oxirgi 50 ta xabar
                        });
                    }
                });
            }
        };

        connectStream();
    }, []);

    return (
        <div style={{ padding: "20px" }}>
            <h2>Kafka SSE Stream</h2>
            <div
                style={{
                    width: "400px",
                    height: "300px",
                    border: "1px solid #ccc",
                    padding: "5px",
                    overflowY: "auto",
                    display: "flex",
                    flexDirection: "column-reverse",
                }}
            >
                {messages.map((msg, idx) => (
                    <p
                        key={idx}
                        style={{
                            margin: "2px 0",
                            padding: "3px 5px",
                            background: "#f4f4f4",
                            borderRadius: "4px",
                            fontFamily: "monospace",
                        }}
                    >
                        {msg}
                    </p>
                ))}
            </div>
        </div>
    );
}

export default App;
