use tokio::sync::{mpsc, oneshot};

enum BankMsg {
    Deposit(u64),

    CheckBalance { resp_tx: oneshot::Sender<u64> },
}

async fn back_actor(mut rx: mpsc::Receiver<BankMsg>) {
    let mut balance: u64 = 0;

    while let Some(msg) = rx.recv().await {
        match msg {
            BankMsg::Deposit(amount) => {
                balance += amount;
                println!("存入: {}, 当前余额: {}", amount, balance);
            }

            BankMsg::CheckBalance { resp_tx } => {
                let _ = resp_tx.send(balance);
            }
        }
    }
}

async fn client(tx: mpsc::Sender<BankMsg>) {
    let (resp_tx, resp_rx) = oneshot::channel();

    tx.send(BankMsg::CheckBalance { resp_tx }).await.unwrap();

    let balance = resp_rx.await.unwrap();
    println!("当前余额：{}", balance);
}

#[tokio::main]
async fn main() {
    print!(">>>系统启动中...");
    // 1. 创建 mpsc 通道（类似建立银行大厅）
    // tx = 发送端 (给用户拿着用), rx = 接收端 (给柜员拿着用)

    let (tx, rx) = mpsc::channel(32);
    tokio::spawn(back_actor(rx));

    let tx_tuhao = tx.clone();
    tokio::spawn(async move {
        tx_tuhao.send(BankMsg::Deposit(1000)).await.unwrap();
        println!("(土豪) 存入了 1000");
        tx_tuhao.send(BankMsg::Deposit(2000)).await.unwrap();
        println!("(土豪) 存入了 2000");
    });

    tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;
    println!(">>> 你去查账了...");
    tokio::spawn(client(tx)).await.unwrap(); // .await 等待查账结束

    println!(">>> 演示结束");
}
