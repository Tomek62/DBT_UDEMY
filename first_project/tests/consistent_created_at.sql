select f.listing_id as f_listing_id, f.review_date, d.listing_id as d_listing_id, d.created_at from {{ref("fact_reviews")}} f 
    left join {{ref("dim_listings_cleansed")}} d 
        on f.listing_id = d.listing_id 
where f.review_date < d.created_at 
limit 10
