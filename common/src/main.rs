use common::wheelworks::Pool;
fn main() {
    let pool = Pool::new(10);
    pool.execute(|| {
        println!("Hello from the thread pool!");
    });
}
