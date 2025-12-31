pub mod client;
pub mod h3_iroh;
pub mod reverse_proxy;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let run_client = false;
    if run_client {
        let addr = "endpointab4gtmplmufe2hq7x7oqqoi3xsyxjdd3zfgz5xu4rferxioarbmlgbyaf5uhi5dqom5c6l3von3tcljrfzzgk3dbpexg4mbonfzg62bnmnqw4ylspexgs4tpnaxgy2lonmxc6aiabiaabjxiqmbqcafmdkaad2edamaqbn7xabk76zybaesatcrib236giaaaaaaaaaabla6taydaeasicmkfahlpyzajedpvgca77vnt2mdamaqcjajriua5n7dect2hmnkass5tipjqmbq";
        let client = client::H3Client::new(addr).await?;
        let uri = "https://drive4.iakl.top/api/v4/site/config/basic".parse::<http::Uri>()?;
        let resp = client.get(&uri).await?;
        let body = resp.body().to_vec();
        let body = String::from_utf8(body)?;
        println!("{:?}", body);
    } else {
        reverse_proxy::run_proxy().await?;
    }

    Ok(())
}
