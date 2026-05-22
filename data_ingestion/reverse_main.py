import logging
import time
import argparse
from datetime import datetime
from reverse_decode_utils import validate_reverse_environment

def setup_logging():
    """Setup logging for reverse processing"""
    log_level = getattr(logging, os.getenv('LOG_LEVEL', 'INFO').upper(), logging.INFO)
    
    logging.basicConfig(
        level=log_level,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
        handlers=[
            logging.StreamHandler(),
            logging.FileHandler(f'reverse_processing_{datetime.now().strftime("%Y%m%d_%H%M%S")}.log')
        ]
    )

def run_step(step_function, step_name):
    """Execute a processing step with error handling and timing"""
    logging.info(f"🔄 Starting {step_name}...")
    start_time = time.time()
    
    try:
        result = step_function()
        elapsed_time = time.time() - start_time
        if result:  # Check if the function returned True (success)
            logging.info(f"✅ {step_name} completed successfully in {elapsed_time:.2f}s")
            return True
        else:
            logging.error(f"❌ {step_name} failed after {elapsed_time:.2f}s (returned False)")
            return False
    except Exception as e:
        elapsed_time = time.time() - start_time
        logging.error(f"❌ {step_name} failed after {elapsed_time:.2f}s: {e}")
        return False

def main():
    """Main reverse processing orchestrator"""
    setup_logging()
    
    # Validate environment before starting
    if not validate_reverse_environment():
        logging.warning("⚠️  Some environment variables are missing, using fallback values")
    
    logging.info("🚀 STARTING REVERSE PROCESSING PIPELINE")
    logging.info("=" * 80)
    
    pipeline_start_time = time.time()
    
    # Import the processing functions
    try:
        from reverse_process_product import reverse_process_product
        from reverse_process_location import reverse_process_location
        from reverse_process_product_location import reverse_process_product_location
        from reverse_process_lane import reverse_process_lane
        from reverse_process_supplier import reverse_process_supplier
        from reverse_process_purchase_requisition import reverse_process_purchase_requisition
        from verify_updates import verify_updates
    except ImportError as e:
        logging.error(f"❌ Failed to import processing scripts: {e}")
        logging.error("💥 Make sure all reverse processing scripts are in the same directory")
        return 1
    
    # Define the processing steps (comment the ones you do not want to run)
    processing_steps = [
        (reverse_process_product, "Product Reverse Processing"),
        (reverse_process_location, "Location Reverse Processing"),
        (reverse_process_product_location, "Product-Location Reverse Processing"),
        (reverse_process_lane, "Lane Reverse Processing"),
        (reverse_process_supplier, "Supplier Reverse Processing"),
        (reverse_process_purchase_requisition, "Purchase Requisition Reverse Processing")
    ]
    
    # Execute processing steps
    successful_steps = 0
    failed_steps = []
    
    for step_function, step_name in processing_steps:
        success = run_step(step_function, step_name)
        if success:
            successful_steps += 1
        else:
            failed_steps.append(step_name)
        time.sleep(2)  # Brief pause between steps
    
    # Run verification
    verification_success = run_step(verify_updates, "Verification")
    
    # Generate summary
    total_time = time.time() - pipeline_start_time
    logging.info("\n" + "=" * 80)
    logging.info("📊 REVERSE PROCESSING SUMMARY")
    logging.info("=" * 80)
    
    logging.info(f"🔄 Processing Steps: {successful_steps}/{len(processing_steps)} successful")
    logging.info(f"✅ Verification: {'PASSED' if verification_success else 'FAILED'}")
    logging.info(f"⏱️  Total Execution Time: {total_time:.2f}s ({total_time/60:.2f} minutes)")
    
    if failed_steps:
        logging.error(f"❌ Failed Steps: {', '.join(failed_steps)}")
        logging.error("💥 Pipeline completed with errors")
        return 1
    else:
        logging.info("🎉 All processing steps completed successfully!")
        return 0

def run_selective(steps_to_run):
    """Run selective processing steps"""
    setup_logging()
    
    # Validate environment
    if not validate_reverse_environment():
        logging.warning("⚠️  Some environment variables are missing, using fallback values")
    
    logging.info(f"🔄 Running selective reverse processing: {', '.join(steps_to_run)}")
    
    pipeline_start_time = time.time()
    
    # Import the processing functions
    try:
        from reverse_process_product import reverse_process_product
        from reverse_process_location import reverse_process_location
        from reverse_process_product_location import reverse_process_product_location
        from reverse_process_lane import reverse_process_lane
        from reverse_process_supplier import reverse_process_supplier
        from reverse_process_purchase_requisition import reverse_process_purchase_requisition
        from verify_updates import verify_updates
    except ImportError as e:
        logging.error(f"❌ Failed to import processing scripts: {e}")
        return 1
    
    # Define step mapping
    step_mapping = {
        'product': (reverse_process_product, "Product Reverse Processing"),
        'location': (reverse_process_location, "Location Reverse Processing"),
        'product_location': (reverse_process_product_location, "Product-Location Reverse Processing"),
        'lane': (reverse_process_lane, "Lane Reverse Processing"),
        'supplier': (reverse_process_supplier, "Supplier Reverse Processing"),
        'purchase_requisition': (reverse_process_purchase_requisition, "Purchase Requisition Reverse Processing"),
        'verify': (verify_updates, "Verification")
    }
    
    # Execute selected steps
    successful_steps = 0
    total_steps = len(steps_to_run)
    failed_steps = []
    
    for step in steps_to_run:
        if step in step_mapping:
            step_function, step_name = step_mapping[step]
            success = run_step(step_function, step_name)
            if success:
                successful_steps += 1
            else:
                failed_steps.append(step_name)
            time.sleep(2)
        else:
            logging.warning(f"⚠️ Unknown step: {step}")
    
    total_time = time.time() - pipeline_start_time
    logging.info(f"✅ Selective processing completed: {successful_steps}/{total_steps} steps successful")
    logging.info(f"⏱️  Total execution time: {total_time:.2f}s")
    
    if failed_steps:
        logging.error(f"❌ Failed steps: {', '.join(failed_steps)}")
        return 1
    else:
        return 0

if __name__ == "__main__":
    import os
    
    parser = argparse.ArgumentParser(description='Reverse Processing Pipeline')
    parser.add_argument('--steps', nargs='+', 
                       choices=['product', 'location', 'product_location', 'lane', 'supplier', 'purchase_requisition', 'verify'],
                       help='Run specific processing steps')
    parser.add_argument('--verify-only', action='store_true',
                       help='Only run verification without processing')
    parser.add_argument('--all', action='store_true',
                       help='Run all processing steps')
    
    args = parser.parse_args()
    
    if args.verify_only:
        try:
            from verify_updates import verify_updates
            setup_logging()
            run_step(verify_updates, "Verification Only")
        except ImportError as e:
            logging.error(f"❌ Failed to import verification script: {e}")
            exit(1)
    elif args.steps:
        exit_code = run_selective(args.steps)
        exit(exit_code)
    elif args.all:
        # Run all steps by modifying the main function temporarily
        import reverse_main as rm
        rm.main.__code__ = rm.main.__code__.replace(
            b'# (reverse_process_product, "Product Reverse Processing"),',
            b'(reverse_process_product, "Product Reverse Processing"),'
        ).replace(
            b'# (reverse_process_location, "Location Reverse Processing"),', 
            b'(reverse_process_location, "Location Reverse Processing"),'
        ).replace(
            b'# (reverse_process_product_location, "Product-Location Reverse Processing"),',
            b'(reverse_process_product_location, "Product-Location Reverse Processing"),'
        ).replace(
            b'# (reverse_process_lane, "Lane Reverse Processing"),',
            b'(reverse_process_lane, "Lane Reverse Processing"),'
        ).replace(
            b'# (reverse_process_supplier, "Supplier Reverse Processing")',
            b'(reverse_process_supplier, "Supplier Reverse Processing")'
        ).replace(
            b'# (reverse_process_purchase_requisition, "Purchase Requisition Reverse Processing")',
            b'(reverse_process_purchase_requisition, "Purchase Requisition Reverse Processing")'
        )
        exit_code = rm.main()
        exit(exit_code)
    else:
        exit_code = main()
        exit(exit_code)

# # Run specific steps
# python reverse_main.py --steps product location

# # Run all steps
# python reverse_main.py --all

# # Run only verification
# python reverse_main.py --verify-only

# # Run selective steps with verification
# python reverse_main.py --steps product_location lane verify

# # Run with default (commented steps in main)
# python reverse_main.py