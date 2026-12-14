import asyncio
import json

from playwright.async_api import async_playwright

URL = "https://trendlyne.com/mutual-fund/amc/101/360-one-asset-management-limited/"


async def main() -> None:
    async with async_playwright() as playwright:
        for headless in (True, False):
            browser = await playwright.chromium.launch(headless=headless)
            context = await browser.new_context(
                locale="en-IN", timezone_id="Asia/Kolkata"
            )
            page = await context.new_page()
            response = await page.goto(URL, wait_until="domcontentloaded", timeout=60_000)
            await page.wait_for_timeout(12_000)
            cookies = await context.cookies()
            body = await page.content()
            print(
                json.dumps(
                    {
                        "headless": headless,
                        "status": response.status if response else None,
                        "title": await page.title(),
                        "url": page.url,
                        "cookies": sorted(item["name"] for item in cookies),
                        "captcha": "Human Verification" in body,
                        "bytes": len(body),
                    }
                ),
                flush=True,
            )
            await browser.close()


asyncio.run(main())
