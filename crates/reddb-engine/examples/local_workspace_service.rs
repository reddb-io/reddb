//! Native test harness for the production desktop service entry point.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let arguments: Vec<_> = std::env::args().skip(1).collect();
    // Opening the database in debug mode exceeds the default Windows main stack.
    std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(move || reddb_engine::query::local_database::service::run(&arguments))?
        .join()
        .expect("workspace service fixture thread panicked")?;
    Ok(())
}
