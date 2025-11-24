import smtplib

try:
    # Connect to localhost:2525 (which maps to the SMTP container)
    server = smtplib.SMTP('localhost', 2525)
    server.set_debuglevel(1)

    msg = """Subject: Container Test

    Test kek!
    """
    
    server.sendmail("host@windows.com", "container@docker.com", msg)
    server.quit()
    print("✅ Email sent!")
except Exception as e:
    print(f"❌ Failed: {e}")
